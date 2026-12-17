package ivm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hajimehoshi/ekuma"
)

// Engine maintains the views of its registered modules over its sources. Its methods are safe
// for concurrent use; work that touches the VM is queued onto the engine's goroutine.
type Engine struct {
	opts   Options
	logger *slog.Logger
	reqs   chan *request
	done   chan struct{}
	closeM sync.Mutex
	closed bool

	// Engine goroutine only.
	vm      *vmHost
	srcIdx  map[string]int
	modules map[string]*module
	order   []string // module IDs in registration order
	nextJS  int
	broken  error

	// Guarded by mu: read from any goroutine.
	mu      sync.Mutex
	offset  string
	batches int64
	sizes   []int
	outputs map[string]*output
	infos   map[string]*moduleView
}

// module is a registered module, owned by the engine goroutine.
type module struct {
	id      string
	jsID    string
	version int
	rec     ModuleRecord
	sources []string
	srcIdx  []int
	outs    []*output
	view    *moduleView
}

// moduleView is the part of a module other goroutines read, under Engine.mu.
type moduleView struct {
	info  ModuleInfo
	stats ModuleStats
}

type request struct {
	ctx   context.Context
	fn    func(ctx context.Context) error
	state atomic.Int32 // 0 queued, 1 started, 2 abandoned
	res   chan error
}

var (
	sourceName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	moduleID   = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]*$`)
)

// New starts an engine. With a Store, it reloads the stored rows and re-registers the stored
// modules (hydrating them) before returning; [Engine.Offset] then says where to resume.
// A stored module that fails to rebuild is left failed and logged; it does not fail New.
func New(ctx context.Context, opts Options) (*Engine, error) {
	if len(opts.Sources) == 0 {
		return nil, errors.New("ivm: no sources")
	}
	if opts.StepTimeout == 0 {
		opts.StepTimeout = 5 * time.Second
	}
	e := &Engine{
		opts:    opts,
		logger:  opts.Logger,
		reqs:    make(chan *request),
		done:    make(chan struct{}),
		srcIdx:  map[string]int{},
		modules: map[string]*module{},
		outputs: map[string]*output{},
		infos:   map[string]*moduleView{},
		sizes:   make([]int, len(opts.Sources)),
	}
	if e.logger == nil {
		e.logger = slog.Default()
	}
	for i, s := range opts.Sources {
		if !sourceName.MatchString(s.Name) {
			return nil, fmt.Errorf("ivm: source name %q must match %s", s.Name, sourceName)
		}
		if s.Key == "" {
			return nil, fmt.Errorf("ivm: source %s has no Key", s.Name)
		}
		if _, dup := e.srcIdx[s.Name]; dup {
			return nil, fmt.Errorf("ivm: duplicate source %s", s.Name)
		}
		e.srcIdx[s.Name] = i
	}
	started := make(chan error, 1)
	go e.loop(ctx, started)
	if err := <-started; err != nil {
		return nil, err
	}
	return e, nil
}

// loop is the engine goroutine: it owns the VM.
func (e *Engine) loop(ctx context.Context, started chan<- error) {
	defer close(e.done)
	if err := e.start(ctx); err != nil {
		if e.opts.Store != nil {
			e.opts.Store.Close()
		}
		started <- err
		return
	}
	started <- nil
	for r := range e.reqs {
		if !r.state.CompareAndSwap(0, 1) {
			continue // the caller gave up while it was queued
		}
		r.res <- e.run(r)
		if r.fn == nil { // Close
			return
		}
	}
}

func (e *Engine) run(r *request) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("ivm: internal panic: %v", p)
			e.logger.Error("ivm: recovered panic", "panic", p)
		}
	}()
	if r.fn == nil {
		e.shutdown()
		return nil
	}
	return r.fn(r.ctx)
}

// do queues fn onto the engine goroutine and waits for it. If ctx ends while fn is queued,
// fn never runs; once it starts, do waits for it to finish.
func (e *Engine) do(ctx context.Context, fn func(ctx context.Context) error) error {
	r := &request{ctx: ctx, fn: fn, res: make(chan error, 1)}
	select {
	case e.reqs <- r:
	case <-e.done:
		return ErrClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-r.res:
		return err
	case <-ctx.Done():
		if r.state.CompareAndSwap(0, 2) {
			return ctx.Err()
		}
		return <-r.res
	}
}

// start builds the VM, reloads stored rows and re-registers stored modules.
func (e *Engine) start(ctx context.Context) error {
	vm, err := newVMHost(ctx, e.logger)
	if err != nil {
		return err
	}
	e.vm = vm
	type src struct {
		Name string `json:"name"`
		Key  string `json:"key"`
	}
	srcs := make([]src, len(e.opts.Sources))
	names := make([]string, len(e.opts.Sources))
	for i, s := range e.opts.Sources {
		srcs[i] = src{s.Name, s.Key}
		names[i] = s.Name
	}
	b, _ := json.Marshal(srcs)
	if _, err := vm.call(ctx, "init", string(b)); err != nil {
		return fmt.Errorf("ivm: init runtime: %w", err)
	}
	st := e.opts.Store
	if st == nil {
		return nil
	}
	if err := st.Open(ctx, names); err != nil {
		return err
	}
	if e.offset, err = st.Offset(ctx); err != nil {
		return fmt.Errorf("ivm: read offset: %w", err)
	}
	for i, name := range names {
		if err := e.loadSource(ctx, i, name); err != nil {
			return err
		}
	}
	if err := e.refreshSizes(ctx); err != nil {
		return err
	}
	recs, err := st.Modules(ctx)
	if err != nil {
		return fmt.Errorf("ivm: read modules: %w", err)
	}
	for _, rec := range recs {
		if _, err := e.install(ctx, rec, nil, false); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			e.logger.Error("ivm: stored module failed to rebuild", "module", rec.ID, "err", err)
			e.failedOnStart(rec, err)
		}
	}
	return nil
}

// loadSource streams a source's stored rows into the VM in chunks of loadChunk rows.
func (e *Engine) loadSource(ctx context.Context, si int, name string) error {
	const loadChunk = 20000
	buf := make([]byte, 0, 1<<20)
	n := 0
	flush := func() error {
		if n == 0 {
			return nil
		}
		buf = append(buf, ']')
		_, err := e.vm.call(ctx, "load", si, string(buf))
		buf, n = buf[:0], 0
		return err
	}
	err := e.opts.Store.Rows(ctx, name, func(key string, row []byte) error {
		if n == 0 {
			buf = append(buf, '[')
		} else {
			buf = append(buf, ',')
		}
		buf = append(buf, '[')
		buf = appendJSONString(buf, key)
		buf = append(buf, ',')
		buf = append(buf, row...)
		buf = append(buf, ']')
		n++
		if n == loadChunk {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil {
		return fmt.Errorf("ivm: load source %s: %w", name, err)
	}
	return nil
}

func appendJSONString(buf []byte, s string) []byte {
	b, _ := json.Marshal(s)
	return append(buf, b...)
}

func (e *Engine) refreshSizes(ctx context.Context) error {
	s, err := e.vm.call(ctx, "sizes")
	if err != nil {
		return err
	}
	var sizes []int
	if err := json.Unmarshal([]byte(s), &sizes); err != nil {
		return err
	}
	e.mu.Lock()
	e.sizes = sizes
	e.mu.Unlock()
	return nil
}

// failedOnStart records a stored module that could not be rebuilt, so Stats shows it and
// Register or Replace can fix it.
func (e *Engine) failedOnStart(rec ModuleRecord, err error) {
	m := &module{id: rec.ID, rec: rec, version: 1}
	m.view = &moduleView{info: ModuleInfo{ID: rec.ID, State: StateFailed, Version: 1, Err: err}}
	m.view.stats = ModuleStats{State: StateFailed, Version: 1, Err: err.Error()}
	e.modules[rec.ID] = m
	e.order = append(e.order, rec.ID)
	e.mu.Lock()
	e.infos[rec.ID] = m.view
	e.mu.Unlock()
}

// Close stops the engine: subscribers get Closed, and the store is closed. Pending calls
// return ErrClosed.
func (e *Engine) Close() error {
	e.closeM.Lock()
	if e.closed {
		e.closeM.Unlock()
		<-e.done
		return nil
	}
	e.closed = true
	e.closeM.Unlock()
	r := &request{ctx: context.Background(), res: make(chan error, 1)}
	select {
	case e.reqs <- r:
		err := <-r.res
		<-e.done
		return err
	case <-e.done:
		return nil
	}
}

func (e *Engine) shutdown() {
	e.mu.Lock()
	for _, o := range e.outputs {
		o.publish(Event{Kind: Closed, Output: o.name, Offset: e.offset})
	}
	e.outputs = map[string]*output{}
	for _, v := range e.infos {
		v.info.State = StateClosed
		v.stats.State = StateClosed
	}
	e.mu.Unlock()
	if e.opts.Store != nil {
		if err := e.opts.Store.Close(); err != nil {
			e.logger.Error("ivm: close store", "err", err)
		}
	}
	e.vm = nil
}

// ---- registration ----

// Register loads, defines and hydrates a module, then makes its outputs live. It returns
// once the outputs are materialized. It works the same at startup and while batches are
// applied (it runs between batches). A module that is already live must be replaced
// instead; a failed one may be registered again.
func (e *Engine) Register(ctx context.Context, m Module) (*ModuleInfo, error) {
	var info *ModuleInfo
	err := e.do(ctx, func(ctx context.Context) error {
		var err error
		info, err = e.registerModule(ctx, m, false)
		return err
	})
	return info, err
}

// Replace hydrates a new version of a live (or failed) module beside the old one and swaps
// them between batches. Subscribers of outputs that the new version keeps get one Reset
// event with the new rows; the others get Closed. If the new version fails, the old one keeps
// running and Replace returns the error.
func (e *Engine) Replace(ctx context.Context, m Module) (*ModuleInfo, error) {
	var info *ModuleInfo
	err := e.do(ctx, func(ctx context.Context) error {
		var err error
		info, err = e.registerModule(ctx, m, true)
		return err
	})
	return info, err
}

func (e *Engine) registerModule(ctx context.Context, m Module, replace bool) (*ModuleInfo, error) {
	if e.broken != nil {
		return nil, e.broken
	}
	rec, err := e.collect(ctx, m)
	if err != nil {
		return nil, err
	}
	if m.ID != "" {
		old := e.modules[m.ID]
		if !replace && old != nil && old.view.info.State != StateFailed {
			return nil, fmt.Errorf("%w: %s", ErrModuleExists, m.ID)
		}
		if replace && old == nil {
			return nil, fmt.Errorf("%w: %s", ErrUnknownModule, m.ID)
		}
	}
	return e.install(ctx, rec, &m, replace)
}

// collect captures a module's entry file as a record; its imports are added while loading.
func (e *Engine) collect(_ context.Context, m Module) (ModuleRecord, error) {
	id := m.ID
	label := id
	if label == "" {
		label = m.Path
	}
	if id != "" && !moduleID.MatchString(id) {
		return ModuleRecord{}, &ModuleError{Module: id, Phase: "load", Message: fmt.Sprintf("module ID must match %s", moduleID)}
	}
	rec := ModuleRecord{ID: id, Files: map[string]string{}, TypeScript: m.TypeScript}
	switch {
	case m.Code != "" && m.Path != "":
		rec.Entry = cleanPath(m.Path)
		rec.Files[rec.Entry] = m.Code
	case m.Code != "":
		if id == "" {
			rec.Entry = "module.js"
		} else {
			rec.Entry = id + ".js"
		}
		if m.TypeScript {
			rec.Entry = rec.Entry[:len(rec.Entry)-3] + ".ts"
		}
		rec.Files[rec.Entry] = m.Code
	case m.Path != "":
		rec.Entry = cleanPath(m.Path)
		if e.opts.ViewsRoot == nil {
			return rec, &ModuleError{Module: label, Phase: "load", Message: "Path given but Options.ViewsRoot is nil"}
		}
	default:
		return rec, &ModuleError{Module: label, Phase: "load", Message: "module has neither Code nor Path"}
	}
	if rec.Entry == "" || rec.Entry == ".." || len(rec.Entry) > 2 && rec.Entry[:3] == "../" {
		return rec, &ModuleError{Module: label, Phase: "load", Message: fmt.Sprintf("path %q leaves the views root", m.Path)}
	}
	return rec, nil
}

// install loads, defines and hydrates rec, then swaps it in. src is the Module given by the
// caller (nil when rebuilding from the store, whose files are complete).
func (e *Engine) install(ctx context.Context, rec ModuleRecord, src *Module, replace bool) (*ModuleInfo, error) {
	label := rec.ID
	if label == "" {
		label = rec.Entry
	}
	var root = e.opts.ViewsRoot
	if src == nil {
		root = nil
	}
	l := newModuleLoad(label, root)
	for p, code := range rec.Files {
		l.files[p] = code
	}
	if rec.TypeScript {
		l.ts[rec.Entry] = true
	}
	e.vm.load = l
	fn, idExport, err := e.evaluate(ctx, l, rec.Entry)
	e.vm.load = nil
	if err != nil {
		return nil, err
	}
	// The module's ID: given, else `export const id`, else the file name.
	id := rec.ID
	switch {
	case id == "" && idExport != "":
		id = idExport
	case id == "":
		id = baseName(rec.Entry)
	case idExport != "" && idExport != id:
		return nil, &ModuleError{Module: id, Phase: "load", Message: fmt.Sprintf("module exports id %q but was registered as %q", idExport, id)}
	}
	if !moduleID.MatchString(id) {
		return nil, &ModuleError{Module: id, Phase: "load", Message: fmt.Sprintf("module ID must match %s", moduleID)}
	}
	old := e.modules[id]
	if src != nil && rec.ID == "" { // the ID was only known now
		if !replace && old != nil && old.view.info.State != StateFailed {
			return nil, fmt.Errorf("%w: %s", ErrModuleExists, id)
		}
		if replace && old == nil {
			return nil, fmt.Errorf("%w: %s", ErrUnknownModule, id)
		}
	}
	rec.ID = id
	rec.Files = l.files

	// Define the graph.
	e.nextJS++
	m := &module{id: id, jsID: fmt.Sprintf("m%d", e.nextJS), rec: rec, version: 1}
	if old != nil {
		m.version = old.version + 1
	}
	m.view = &moduleView{info: ModuleInfo{ID: id, State: StateHydrating, Version: m.version}}
	if old != nil && old.view.info.State == StateLive {
		e.setState(old, StateReplacing, nil)
	} else if old == nil {
		e.mu.Lock()
		e.infos[id] = m.view
		e.mu.Unlock()
	}
	restore := func() {
		if old != nil && old.view.info.State == StateReplacing {
			e.setState(old, StateLive, nil)
		}
		if old == nil {
			e.mu.Lock()
			delete(e.infos, id)
			e.mu.Unlock()
		}
	}
	defJSON, err := e.vm.call(ctx, "define", m.jsID, fn)
	if err != nil {
		e.vm.call(context.Background(), "drop", m.jsID)
		restore()
		return nil, &ModuleError{Module: id, Phase: "define", Message: describe(ctx, err), Err: err}
	}
	var def struct {
		Sources []string `json:"sources"`
		Outputs []struct {
			Name    string `json:"name"`
			Indexed bool   `json:"indexed"`
		} `json:"outputs"`
	}
	if err := json.Unmarshal([]byte(defJSON), &def); err != nil {
		restore()
		return nil, err
	}
	m.sources = def.Sources
	for _, s := range def.Sources {
		m.srcIdx = append(m.srcIdx, e.srcIdx[s])
	}
	for _, o := range def.Outputs {
		m.outs = append(m.outs, newOutput(id+"/"+o.Name, o.Indexed))
	}

	// Hydrate: every current source row, as one batch.
	hctx := ctx
	if e.opts.HydrateTimeout > 0 {
		var cancel context.CancelFunc
		hctx, cancel = context.WithTimeout(ctx, e.opts.HydrateTimeout)
		defer cancel()
	}
	t0 := time.Now()
	out, err := e.vm.call(hctx, "hydrate", m.jsID)
	var es []entry
	if err == nil {
		es, err = decodeEntries(out)
	}
	if err == nil {
		_, err = materialize(m.outs, es)
	}
	hydrateTime := time.Since(t0)
	if err != nil {
		e.vm.call(context.Background(), "drop", m.jsID)
		restore()
		return nil, &ModuleError{Module: id, Phase: "hydrate", Message: describe(ctx, err), Err: err}
	}

	if src != nil && e.opts.Store != nil {
		if err := e.opts.Store.PutModule(ctx, rec); err != nil {
			e.vm.call(context.Background(), "drop", m.jsID)
			restore()
			return nil, &ModuleError{Module: id, Phase: "persist", Message: err.Error(), Err: err}
		}
	}

	// Swap in, between batches.
	outNames := make([]string, len(m.outs))
	for i, o := range m.outs {
		outNames[i] = o.name
	}
	info := ModuleInfo{ID: id, State: StateLive, Version: m.version, Sources: m.sources, Outputs: outNames, HydrateTime: hydrateTime}
	e.mu.Lock()
	m.view.info = info
	m.view.stats = ModuleStats{State: StateLive, Version: m.version, HydrateTime: hydrateTime}
	e.infos[id] = m.view
	newOuts := map[string]*output{}
	for _, o := range m.outs {
		newOuts[o.name] = o
	}
	if old != nil {
		for _, o := range old.outs {
			if e.outputs[o.name] == o {
				delete(e.outputs, o.name)
			}
			if no := newOuts[o.name]; no != nil {
				ev := Event{Kind: Reset, Output: o.name, Offset: e.offset, Rows: no.snapshotRows()}
				for s := range o.subs {
					s.out = no
					no.subs[s] = struct{}{}
					s.send(ev)
				}
				o.subs = nil
			} else {
				o.publish(Event{Kind: Closed, Output: o.name, Offset: e.offset})
			}
		}
	}
	for _, o := range m.outs {
		e.outputs[o.name] = o
	}
	e.mu.Unlock()
	if old != nil {
		if old.jsID != "" {
			e.vm.call(context.Background(), "drop", old.jsID)
		}
		e.order = slices.DeleteFunc(e.order, func(s string) bool { return s == id })
	}
	e.modules[id] = m
	e.order = append(e.order, id)
	res := info
	return &res, nil
}

// evaluate links and runs a module and returns its default export and `id` export.
func (e *Engine) evaluate(ctx context.Context, l *moduleLoad, entry string) (fnVal any, id string, err error) {
	mod, err := e.vm.module(ctx, l, entry)
	if err != nil {
		return nil, "", err
	}
	fail := func(phase string, err error) (any, string, error) {
		if l.err != nil {
			return nil, "", l.err
		}
		return nil, "", &ModuleError{Module: l.id, Phase: phase, Message: describe(ctx, err), Err: err}
	}
	if err := mod.Link(ctx); err != nil {
		return fail("link", err)
	}
	p, err := mod.Evaluate(ctx)
	if err != nil {
		return fail("evaluate", err)
	}
	if p.IsPromise() {
		switch st, v := p.PromiseState(); st {
		case ekuma.PromiseRejected:
			return fail("evaluate", &ekuma.ScriptError{Value: v})
		case ekuma.PromisePending:
			return fail("evaluate", errors.New("the module did not finish evaluating (top-level await on something that never settles)"))
		}
	}
	ns, err := mod.Namespace(ctx)
	if err != nil {
		return fail("evaluate", err)
	}
	def, err := ns.Get(ctx, "default")
	if err != nil {
		return fail("evaluate", err)
	}
	idv, err := ns.Get(ctx, "id")
	if err != nil {
		return fail("evaluate", err)
	}
	if !idv.IsUndefined() {
		id = idv.String()
	}
	return def, id, nil
}

func (e *Engine) setState(m *module, st ModuleState, err error) {
	e.mu.Lock()
	m.view.info.State = st
	m.view.stats.State = st
	if err != nil {
		m.view.info.Err = err
		m.view.stats.Err = err.Error()
	}
	e.mu.Unlock()
}

// Unregister removes a module; its subscribers get Closed.
func (e *Engine) Unregister(ctx context.Context, id string) error {
	return e.do(ctx, func(ctx context.Context) error {
		m := e.modules[id]
		if m == nil {
			return fmt.Errorf("%w: %s", ErrUnknownModule, id)
		}
		if e.opts.Store != nil {
			if err := e.opts.Store.DeleteModule(ctx, id); err != nil {
				return err
			}
		}
		if m.jsID != "" {
			e.vm.call(context.Background(), "drop", m.jsID)
		}
		delete(e.modules, id)
		e.order = slices.DeleteFunc(e.order, func(s string) bool { return s == id })
		e.mu.Lock()
		for _, o := range m.outs {
			if e.outputs[o.name] == o {
				delete(e.outputs, o.name)
			}
			o.publish(Event{Kind: Closed, Output: o.name, Offset: e.offset})
		}
		m.view.info.State = StateClosed
		m.view.stats.State = StateClosed
		delete(e.infos, id)
		e.mu.Unlock()
		return nil
	})
}

// failModule takes a module out of service after an error in a step.
func (e *Engine) failModule(m *module, err error) {
	e.logger.Error("ivm: module failed", "module", m.id, "err", err)
	e.vm.call(context.Background(), "drop", m.jsID)
	m.jsID = ""
	e.mu.Lock()
	m.view.info.State = StateFailed
	m.view.info.Err = err
	m.view.stats.State = StateFailed
	m.view.stats.Err = err.Error()
	for _, o := range m.outs {
		if e.outputs[o.name] == o {
			delete(e.outputs, o.name)
		}
		o.publish(Event{Kind: Failed, Output: o.name, Offset: e.offset, Err: err})
	}
	e.mu.Unlock()
}

// ---- applying batches ----

type preparedBatch struct {
	offset  string
	stored  []StoredChange
	js      []byte
	touched []bool // per source
}

// prepare validates a batch and encodes it, off the engine goroutine.
func (e *Engine) prepare(b Batch) (*preparedBatch, error) {
	p := &preparedBatch{offset: b.Offset, touched: make([]bool, len(e.opts.Sources))}
	p.stored = make([]StoredChange, 0, len(b.Changes))
	size := 2
	for _, c := range b.Changes {
		size += len(c.Row) + len(c.Key) + 16
	}
	js := make([]byte, 0, size)
	js = append(js, '[')
	for i, c := range b.Changes {
		if c.err != nil {
			return nil, fmt.Errorf("ivm: change %d: %w", i, c.err)
		}
		si, ok := e.srcIdx[c.Source]
		if !ok {
			return nil, fmt.Errorf("ivm: change %d: unknown source %q", i, c.Source)
		}
		key := c.Key
		var row []byte
		switch c.Op {
		case OpUpsert:
			if !json.Valid(c.Row) {
				return nil, fmt.Errorf("ivm: change %d (%s): row is not valid JSON", i, c.Source)
			}
			kraw, found, err := topLevelField(c.Row, e.opts.Sources[si].Key)
			if err != nil {
				return nil, fmt.Errorf("ivm: change %d (%s): %w", i, c.Source, err)
			}
			if !found {
				return nil, fmt.Errorf("ivm: change %d (%s): row has no key field %q", i, c.Source, e.opts.Sources[si].Key)
			}
			if key, err = keyString(kraw); err != nil {
				return nil, fmt.Errorf("ivm: change %d (%s): %w", i, c.Source, err)
			}
			row = c.Row
		case OpDelete:
		default:
			return nil, fmt.Errorf("ivm: change %d: invalid op %v", i, c.Op)
		}
		p.stored = append(p.stored, StoredChange{Source: c.Source, Key: key, Row: row})
		p.touched[si] = true
		if i > 0 {
			js = append(js, ',')
		}
		js = append(js, '[')
		js = appendInt(js, si)
		js = append(js, ',')
		js = appendJSONString(js, key)
		js = append(js, ',')
		if row == nil {
			js = append(js, "null"...)
		} else {
			js = append(js, row...)
		}
		js = append(js, ']')
	}
	p.js = append(js, ']')
	return p, nil
}

func appendInt(b []byte, i int) []byte { return strconv.AppendInt(b, int64(i), 10) }

// Apply applies a batch atomically: it persists the rows and offset (with a Store), updates
// the source rows, steps every module that reads a changed source, updates the outputs and
// queues one event per changed output. A module that throws or exceeds StepTimeout fails
// alone. Apply never waits for subscribers.
//
// ctx can cancel Apply until the batch is committed; after that the batch completes.
func (e *Engine) Apply(ctx context.Context, b Batch) error {
	p, err := e.prepare(b)
	if err != nil {
		return err
	}
	return e.do(ctx, func(ctx context.Context) error { return e.apply(ctx, p) })
}

func (e *Engine) apply(ctx context.Context, p *preparedBatch) (err error) {
	if e.broken != nil {
		return e.broken
	}
	if e.opts.Store != nil {
		if err := e.opts.Store.Commit(ctx, p.offset, p.stored); err != nil {
			return fmt.Errorf("ivm: commit batch: %w", err)
		}
	}
	// Committed: from here the batch must reach the VM, whatever the caller's context does.
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("%w: panic while applying a committed batch: %v", ErrBroken, p)
			e.broken = err
		}
	}()
	bg := context.Background()
	if len(p.stored) > 0 {
		if _, err := e.vm.call(bg, "apply", string(p.js)); err != nil {
			e.broken = fmt.Errorf("%w: update sources: %v", ErrBroken, err)
			return e.broken
		}
	}
	type stepResult struct {
		m       *module
		changes map[*output][]RowChange
		dur     time.Duration
	}
	var results []stepResult
	for _, id := range e.order {
		m := e.modules[id]
		if m.jsID == "" || m.view.info.State == StateFailed || !touches(m, p.touched) {
			continue
		}
		sctx, cancel := bg, context.CancelFunc(func() {})
		if e.opts.StepTimeout > 0 {
			sctx, cancel = context.WithTimeout(bg, e.opts.StepTimeout)
		}
		t0 := time.Now()
		out, err := e.vm.call(sctx, "step", m.jsID)
		dur := time.Since(t0)
		timedOut := sctx.Err() != nil
		cancel()
		var changes map[*output][]RowChange
		if err == nil {
			var es []entry
			if es, err = decodeEntries(out); err == nil {
				e.mu.Lock()
				changes, err = materialize(m.outs, es)
				e.mu.Unlock()
			}
		}
		if err != nil {
			msg := describe(bg, err)
			if timedOut {
				msg = fmt.Sprintf("step exceeded StepTimeout (%v)", e.opts.StepTimeout)
				err = context.DeadlineExceeded
			}
			e.failModule(m, &ModuleError{Module: m.id, Phase: "step", Message: msg, Err: err})
			continue
		}
		results = append(results, stepResult{m, changes, dur})
	}
	if len(p.stored) > 0 {
		if _, err := e.vm.call(bg, "endBatch"); err != nil {
			e.broken = fmt.Errorf("%w: end batch: %v", ErrBroken, err)
			return e.broken
		}
		if err := e.refreshSizes(bg); err != nil {
			e.broken = fmt.Errorf("%w: sizes: %v", ErrBroken, err)
			return e.broken
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if p.offset != "" {
		e.offset = p.offset
	}
	e.batches++
	for _, r := range results {
		st := &r.m.view.stats
		st.Steps++
		st.StepTotal += r.dur
		st.LastStep = r.dur
		st.StepMax = max(st.StepMax, r.dur)
		for _, o := range r.m.outs {
			if ch := r.changes[o]; len(ch) > 0 {
				o.publish(Event{Kind: Changes, Output: o.name, Offset: e.offset, Changes: ch})
			}
		}
	}
	return nil
}

func touches(m *module, touched []bool) bool {
	for _, si := range m.srcIdx {
		if touched[si] {
			return true
		}
	}
	return false
}

// ---- reading ----

// Offset returns the offset of the last applied batch (after a restart: the last committed
// one), where the caller's change stream should resume.
func (e *Engine) Offset() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.offset
}

// Snapshot returns an output's rows at a batch boundary. It does not wait for the engine
// goroutine, so it is fast even while a module hydrates.
func (e *Engine) Snapshot(ctx context.Context, name string) (*Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	o := e.outputs[name]
	if o == nil {
		return nil, e.unknownOutput(name)
	}
	return &Snapshot{Output: name, Offset: e.offset, Indexed: o.indexed, Rows: o.snapshotRows()}, nil
}

// unknownOutput explains a missing output; e.mu must be held.
func (e *Engine) unknownOutput(name string) error {
	for id, v := range e.infos {
		if len(name) > len(id) && name[:len(id)] == id && name[len(id)] == '/' && v.info.Err != nil {
			return fmt.Errorf("%w: %s (module %s failed: %v)", ErrUnknownOutput, name, id, v.info.Err)
		}
	}
	return fmt.Errorf("%w: %s", ErrUnknownOutput, name)
}

// Subscribe follows an output's changes. Events arrive in batch order; see [Event] for the
// kinds. Close the subscription when done.
func (e *Engine) Subscribe(name string, opts SubscribeOptions) (*Subscription, error) {
	if opts.Buffer <= 0 {
		opts.Buffer = 64
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	select {
	case <-e.done:
		return nil, ErrClosed
	default:
	}
	o := e.outputs[name]
	if o == nil {
		return nil, e.unknownOutput(name)
	}
	s := &Subscription{e: e, out: o, ch: make(chan Event, opts.Buffer+1), buffer: opts.Buffer}
	o.subs[s] = struct{}{}
	if opts.Snapshot {
		s.send(Event{Kind: Reset, Output: name, Offset: e.offset, Rows: o.snapshotRows()})
	}
	return s, nil
}

// Module returns the description of a registered module.
func (e *Engine) Module(id string) (*ModuleInfo, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	v := e.infos[id]
	if v == nil {
		return nil, fmt.Errorf("%w: %s", ErrUnknownModule, id)
	}
	info := v.info
	return &info, nil
}

// Modules lists the registered modules.
func (e *Engine) Modules() []ModuleInfo {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]ModuleInfo, 0, len(e.infos))
	for _, v := range e.infos {
		out = append(out, v.info)
	}
	slices.SortFunc(out, func(a, b ModuleInfo) int {
		if a.ID < b.ID {
			return -1
		} else if a.ID > b.ID {
			return 1
		}
		return 0
	})
	return out
}

// Stats reports rows per source, per-module times, output sizes and the process heap.
func (e *Engine) Stats() Stats {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	e.mu.Lock()
	defer e.mu.Unlock()
	st := Stats{
		Offset:    e.offset,
		Batches:   e.batches,
		Sources:   map[string]int{},
		Modules:   map[string]ModuleStats{},
		Outputs:   map[string]int{},
		HeapAlloc: ms.HeapAlloc,
	}
	for i, s := range e.opts.Sources {
		if i < len(e.sizes) {
			st.Sources[s.Name] = e.sizes[i]
		}
	}
	for id, v := range e.infos {
		st.Modules[id] = v.stats
	}
	for name, o := range e.outputs {
		st.Outputs[name] = len(o.rows)
	}
	return st
}

func baseName(p string) string {
	for i := len(p) - 1; i >= 0; i-- {
		if p[i] == '/' {
			p = p[i+1:]
			break
		}
	}
	for i := len(p) - 1; i > 0; i-- {
		if p[i] == '.' {
			return p[:i]
		}
	}
	return p
}

func cleanPath(p string) string {
	return path.Clean(strings.TrimLeft(p, "/"))
}
