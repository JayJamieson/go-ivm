// Package ivm keeps live, incrementally maintained views over changing data.
//
// An [Engine] holds the current row of every source key and a set of view modules. A view
// module is a small JavaScript (or TypeScript) ES module whose default export builds a
// @tanstack/db-ivm dataflow graph over the sources and returns named output streams of
// [key, row] pairs. The engine feeds each batch of changes through every module's graph and
// keeps the outputs materialized by key, so callers can take snapshots or subscribe to
// upserts and deletes.
//
// JavaScript runs on ekuma, a pure-Go interpreter, so there's no cgo or Node.js involved.
// Each Engine is one VM running on one goroutine. Methods are safe for concurrent use and
// queue work onto that goroutine. For parallelism, run several engines, e.g. one per tenant.
//
// With a [Store], the engine persists source rows, the stream offset and the module
// registry. Views aren't persisted. On start the engine reloads the rows and re-registers the
// modules, which rebuilds every view, and [Engine.Offset] says where to resume the change
// stream.
package ivm

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"time"
)

// Source declares an input collection. Key is the top-level field that identifies a row,
// and its value must be a string or a number.
type Source struct {
	Name string
	Key  string
}

// Options configures an [Engine].
type Options struct {
	// Sources are the input collections. Names must match [A-Za-z_][A-Za-z0-9_]*.
	Sources []Source

	// ViewsRoot is where module paths and relative imports resolve. It may be nil when every
	// module is registered with its Code and imports only "ivm".
	ViewsRoot fs.FS

	// Store persists sources, the offset and the module registry. If nil, everything is kept
	// in memory and the caller has to re-feed its sources after a restart.
	Store Store

	// StepTimeout limits how long one module can spend on one batch. A module that goes over
	// fails and the others carry on. Zero means 5s and a negative value means no limit.
	StepTimeout time.Duration

	// RegisterTimeout limits loading, defining and hydrating a module, in addition to the
	// Register or Replace context. On start it applies to each stored module's rebuild.
	// Zero means only the context applies.
	RegisterTimeout time.Duration

	// Logger receives console output from view modules and engine notices.
	// Nil means slog.Default().
	Logger *slog.Logger
}

// Module is a view module to register. Set Code, Path or both:
//   - Code only: relative imports resolve from the root of ViewsRoot.
//   - Path only: the file is read from ViewsRoot.
//   - Both: Code is used as the contents of the file at Path.
//
// The module and everything it imports are captured when it's registered and saved with
// it, so a restart rebuilds the same code even if ViewsRoot changes. Use [Engine.Replace] to
// deploy new code.
type Module struct {
	// ID names the module; outputs are "<ID>/<output>". If empty, the module's
	// `export const id` is used, then the base name of Path.
	ID   string
	Path string
	Code string
	// TypeScript marks Code as TypeScript. Files ending in .ts or .mts always are.
	TypeScript bool
}

// Op is the kind of a change.
type Op uint8

const (
	OpUpsert Op = iota + 1
	OpDelete
)

func (o Op) String() string {
	switch o {
	case OpUpsert:
		return "upsert"
	case OpDelete:
		return "delete"
	}
	return fmt.Sprintf("Op(%d)", uint8(o))
}

// MarshalText makes Op readable in JSON.
func (o Op) MarshalText() ([]byte, error) { return []byte(o.String()), nil }

// Change is one source change in a [Batch]. Build it with [Upsert] or [Delete].
type Change struct {
	Source string
	Op     Op
	// Key identifies the row to delete, as the key's string form (what JavaScript's String()
	// gives, so "42" for the number 42). Upserts read the key from Row.
	Key string
	// Row is the new row, a JSON object, for upserts.
	Row json.RawMessage
	err error
}

// Upsert inserts or replaces a row. row is JSON text ([]byte, json.RawMessage or string) or
// any value that encoding/json can marshal into an object.
func Upsert(source string, row any) Change {
	c := Change{Source: source, Op: OpUpsert}
	switch r := row.(type) {
	case json.RawMessage:
		c.Row = r
	case []byte:
		c.Row = r
	case string:
		c.Row = json.RawMessage(r)
	default:
		c.Row, c.err = json.Marshal(row)
	}
	return c
}

// Delete removes the row with the given key (its string form) if it exists.
func Delete(source, key string) Change {
	return Change{Source: source, Op: OpDelete, Key: key}
}

// Batch is a set of changes applied atomically. Offset is the caller's position in its
// change stream after this batch. An empty Offset keeps the previous one.
//
// Most of the cost is per batch and per module rather than per row, so it's worth batching
// changes for 50-250ms or a few hundred rows.
type Batch struct {
	Offset  string
	Changes []Change
}

// Row is one row of a materialized output.
type Row struct {
	// Key is the JSON text of the output key (a string or a number).
	Key json.RawMessage `json:"key"`
	Row json.RawMessage `json:"row"`
	// Index is the row's fractional index in ordered outputs (topK, groupedTopK, orderBy,
	// groupedOrderBy), and is empty otherwise. Rows sort by comparing Index as bytes. The
	// labels change across restarts and replacements but the order they give doesn't.
	Index string `json:"index,omitempty"`
}

// RowChange is one change to a materialized output.
type RowChange struct {
	Op    Op              `json:"op"`
	Key   json.RawMessage `json:"key"`
	Row   json.RawMessage `json:"row,omitempty"` // nil for deletes
	Index string          `json:"index,omitempty"`
}

// Snapshot is the content of an output at a batch boundary.
type Snapshot struct {
	Output  string
	Offset  string
	Indexed bool
	// Rows are sorted by Index for ordered outputs. Other outputs are sorted by key, with
	// numbers first.
	Rows []Row
}

// EventKind tells what an [Event] carries.
type EventKind uint8

const (
	// Changes carries the output's changes from one batch.
	Changes EventKind = iota + 1
	// Reset carries the whole output in Rows and replaces whatever the subscriber had. It's
	// sent first when SubscribeOptions.Snapshot is set, and after a module is replaced.
	Reset
	// Resync means the subscriber fell behind and was dropped. Subscribe again to continue.
	// The channel is closed after it.
	Resync
	// Failed means the module failed; Err says why. The channel is closed after it.
	Failed
	// Closed means the output is gone, because the module was unregistered, replaced by a
	// version without it, or the engine was closed. The channel is closed after it.
	Closed
)

func (k EventKind) String() string {
	switch k {
	case Changes:
		return "changes"
	case Reset:
		return "reset"
	case Resync:
		return "resync"
	case Failed:
		return "failed"
	case Closed:
		return "closed"
	}
	return fmt.Sprintf("EventKind(%d)", uint8(k))
}

// Event is delivered to subscribers. Its slices are shared between subscribers and must not
// be modified.
type Event struct {
	Kind   EventKind
	Output string
	// Offset is the offset of the batch that produced the event, or the current offset.
	Offset  string
	Changes []RowChange // Changes
	Rows    []Row       // Reset
	Err     error       // Failed
}

// SubscribeOptions configures a subscription.
type SubscribeOptions struct {
	// Buffer is how many unread events can queue up before the subscriber is dropped with a
	// Resync event. Apply never waits on subscribers. Zero means 64.
	Buffer int
	// Snapshot sends the current rows as a Reset event first. It's taken under the same lock
	// as the subscription, so no change is missed or delivered twice.
	Snapshot bool
}

// ModuleState is the lifecycle state of a module.
type ModuleState uint8

const (
	StateHydrating ModuleState = iota + 1
	StateLive
	StateReplacing // live, with a new version hydrating beside it
	StateFailed
	StateClosed
)

func (s ModuleState) String() string {
	switch s {
	case StateHydrating:
		return "hydrating"
	case StateLive:
		return "live"
	case StateReplacing:
		return "replacing"
	case StateFailed:
		return "failed"
	case StateClosed:
		return "closed"
	}
	return fmt.Sprintf("ModuleState(%d)", uint8(s))
}

// MarshalText makes ModuleState readable in JSON.
func (s ModuleState) MarshalText() ([]byte, error) { return []byte(s.String()), nil }

// ModuleInfo describes a registered module.
type ModuleInfo struct {
	ID      string
	State   ModuleState
	Version int // 1 at registration, +1 per replacement
	Sources []string
	// Outputs are the full output names, "<ID>/<name>".
	Outputs     []string
	HydrateTime time.Duration
	Err         error // why the module failed
}

// ModuleStats are a module's counters in [Stats].
type ModuleStats struct {
	State       ModuleState   `json:"state"`
	Version     int           `json:"version"`
	HydrateTime time.Duration `json:"hydrateNs"`
	Steps       int64         `json:"steps"`
	StepTotal   time.Duration `json:"stepTotalNs"`
	StepMax     time.Duration `json:"stepMaxNs"`
	LastStep    time.Duration `json:"lastStepNs"`
	Err         string        `json:"err,omitempty"`
}

// Stats is a point-in-time report of an engine.
type Stats struct {
	Offset  string                 `json:"offset"`
	Batches int64                  `json:"batches"`
	Sources map[string]int         `json:"sources"` // rows per source
	Modules map[string]ModuleStats `json:"modules"`
	Outputs map[string]int         `json:"outputs"` // rows per output
	// HeapAlloc is the Go heap for the whole process, which includes every engine's VM.
	// ekuma can't account memory per VM, so limit it per process with GOMEMLIMIT or a cgroup.
	HeapAlloc uint64 `json:"heapAlloc"`
}

// ModuleError reports a module that could not be loaded, defined, hydrated or stepped.
type ModuleError struct {
	Module string
	// Phase is where it failed: load, transpile, parse, link, evaluate, define, hydrate,
	// step or persist.
	Phase   string
	Message string
	Err     error // the underlying error, such as context.DeadlineExceeded
}

func (e *ModuleError) Error() string {
	return fmt.Sprintf("ivm: module %s: %s: %s", e.Module, e.Phase, e.Message)
}

func (e *ModuleError) Unwrap() error { return e.Err }

var (
	// ErrClosed is returned by methods of a closed engine.
	ErrClosed = errors.New("ivm: engine closed")
	// ErrUnknownOutput is returned for an output that does not exist or is not live.
	ErrUnknownOutput = errors.New("ivm: unknown output")
	// ErrUnknownModule is returned for a module that is not registered.
	ErrUnknownModule = errors.New("ivm: unknown module")
	// ErrModuleExists is returned by Register for a live module; use Replace.
	ErrModuleExists = errors.New("ivm: module already registered")
	// ErrBroken means the engine's VM no longer matches its store. Close and reopen the
	// engine to rebuild from the store.
	ErrBroken = errors.New("ivm: engine broken")
)
