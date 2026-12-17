package ivm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"
)

func newTestEngine(t testing.TB, opts Options) *Engine {
	t.Helper()
	if opts.Sources == nil {
		opts.Sources = scenarioSources
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.NewTextHandler(testWriter{t}, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	eng, err := New(context.Background(), opts)
	must(t, err)
	t.Cleanup(func() { eng.Close() })
	return eng
}

type testWriter struct{ t testing.TB }

func (w testWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimRight(string(p), "\n"))
	return len(p), nil
}

// countView counts orders per status; small and fast for lifecycle tests.
const countView = `
import { sumBy } from "ivm"
export default ({ source }) => ({
  byStatus: source("orders").pipe(sumBy(([, o]) => o.status, { n: () => 1 })),
})`

func snapshotMap(t testing.TB, eng *Engine, name string) map[string]string {
	t.Helper()
	s, err := eng.Snapshot(context.Background(), name)
	must(t, err)
	m := map[string]string{}
	for _, r := range s.Rows {
		m[string(r.Key)] = string(r.Row)
	}
	return m
}

func TestUpsertDeleteSemantics(t *testing.T) {
	ctx := context.Background()
	eng := newTestEngine(t, Options{})
	_, err := eng.Register(ctx, Module{ID: "all", Code: `
import { map } from "ivm"
export default ({ source }) => ({ orders: source("orders") })`})
	must(t, err)
	must(t, eng.Apply(ctx, Batch{Changes: []Change{
		Upsert("orders", `{"id":1,"status":"a"}`),
		Upsert("orders", `{"id":"x","status":"b"}`),
		Upsert("orders", map[string]any{"id": 2.5, "status": "c"}),
	}}))
	must(t, eng.Apply(ctx, Batch{Changes: []Change{
		Upsert("orders", `{"id":1,"status":"a2"}`), // replaces
		Delete("orders", "2.5"),
		Delete("orders", "missing"), // no-op
		Upsert("orders", `{"id":"y","status":"tmp"}`),
		Delete("orders", "y"), // within one batch
	}}))
	got := snapshotMap(t, eng, "all/orders")
	want := map[string]string{`1`: `{"id":1,"status":"a2"}`, `"x"`: `{"id":"x","status":"b"}`}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// Invalid changes are rejected before anything is applied.
	for _, c := range []Change{
		Upsert("orders", `{"status":"no key"}`),
		Upsert("orders", `{"id":true}`),
		Upsert("orders", `not json`),
		Upsert("nope", `{"id":1}`),
		Upsert("orders", make(chan int)),
	} {
		if err := eng.Apply(ctx, Batch{Changes: []Change{Upsert("orders", `{"id":9}`), c}}); err == nil {
			t.Errorf("change %+v: no error", c)
		}
	}
	if _, ok := snapshotMap(t, eng, "all/orders")["9"]; ok {
		t.Error("a rejected batch was partly applied")
	}
}

func TestKeyString(t *testing.T) {
	for in, want := range map[string]string{
		`42`: "42", `-0`: "0", `1.0`: "1", `1e2`: "100", `1.5e-7`: "1.5e-7", `1e21`: "1e+21", `0.1`: "0.1",
		`"a\"b"`: `a"b`, `123456789012`: "123456789012",
	} {
		got, err := keyString([]byte(in))
		if err != nil || got != want {
			t.Errorf("keyString(%s) = %q, %v; want %q", in, got, err, want)
		}
	}
	row := []byte(`{"a":{"id":1,"x":[1,"}"]}, "id" : "k", "id":3}`)
	v, ok, err := topLevelField(row, "id")
	if err != nil || !ok || string(v) != `"k"` {
		t.Errorf("topLevelField = %s, %v, %v", v, ok, err)
	}
}

// TestRuntimeLifecycle registers, replaces and unregisters modules while other goroutines
// apply batches, and checks every view against a recomputation at the end.
func TestRuntimeLifecycle(t *testing.T) {
	ctx := context.Background()
	s := newScenario(300, 3000)
	eng := newTestEngine(t, Options{ViewsRoot: os.DirFS("testdata/views")})
	must(t, eng.Apply(ctx, Batch{Offset: "0", Changes: s.initial()}))
	_, err := eng.Register(ctx, Module{ID: "a", Path: "scenario/sumby.js"})
	must(t, err)
	sub, err := eng.Subscribe("a/byStatus", SubscribeOptions{Buffer: 10000, Snapshot: true})
	must(t, err)

	// The scenario generator is not safe for concurrent use: one goroutine applies.
	stop := make(chan struct{})
	applied := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stop:
				applied <- nil
				return
			default:
			}
			if err := eng.Apply(ctx, s.batch(50)); err != nil {
				applied <- err
				return
			}
		}
	}()
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 3 {
			id := "b" + strconv.Itoa(i)
			if _, err := eng.Register(ctx, Module{ID: id, Path: "scenario/groupby_keyed.js"}); err != nil {
				errs <- err
				return
			}
			if _, err := eng.Replace(ctx, Module{ID: id, Path: "scenario/sumby.js"}); err != nil {
				errs <- err
				return
			}
			if i < 2 {
				if err := eng.Unregister(ctx, id); err != nil {
					errs <- err
					return
				}
			}
		}
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 3 {
			if _, err := eng.Replace(ctx, Module{ID: "a", Path: "scenario/groupby.js"}); err != nil {
				errs <- err
				return
			}
			if _, err := eng.Replace(ctx, Module{ID: "a", Path: "scenario/sumby.js"}); err != nil {
				errs <- err
				return
			}
		}
	}()
	wg.Wait()
	close(stop)
	must(t, <-applied)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	s.check(t, eng, "a")
	s.check(t, eng, "b2")
	for _, id := range []string{"b0", "b1"} {
		if _, err := eng.Module(id); !errors.Is(err, ErrUnknownModule) {
			t.Errorf("module %s: %v, want ErrUnknownModule", id, err)
		}
	}
	info, err := eng.Module("a")
	must(t, err)
	if info.Version != 7 || info.State != StateLive {
		t.Errorf("module a: %+v", info)
	}

	// The subscriber's view, built from its events, matches the final snapshot: Reset after
	// each replacement, Changes in between.
	view := map[string]string{}
	resets := 0
	for done := false; !done; {
		select {
		case ev := <-sub.Events():
			switch ev.Kind {
			case Reset:
				resets++
				view = map[string]string{}
				for _, r := range ev.Rows {
					view[string(r.Key)] = string(r.Row)
				}
			case Changes:
				for _, c := range ev.Changes {
					if c.Op == OpDelete {
						delete(view, string(c.Key))
					} else {
						view[string(c.Key)] = string(c.Row)
					}
				}
			default:
				t.Fatalf("unexpected event %v", ev.Kind)
			}
		default:
			done = true
		}
	}
	if resets != 7 { // the initial snapshot and six replacements
		t.Errorf("%d resets, want 7", resets)
	}
	if want := snapshotMap(t, eng, "a/byStatus"); fmt.Sprint(view) != fmt.Sprint(want) {
		t.Errorf("subscriber view %v, snapshot %v", view, want)
	}
}

func TestRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db := filepath.Join(dir, "state.db")
	views := fstest.MapFS{
		"sales.js":       {Data: mustRead(t, "testdata/views/sales.js")},
		"lib/regions.js": {Data: []byte(`export const regionOf = ([, [, c]]) => c.region`)},
		"limits.json":    {Data: []byte(`{"top": 3}`)},
		"top.ts": {Data: []byte(`
import { join, sumBy, topK } from "ivm"
import { regionOf } from "./lib/regions.js"
import limits from "./limits.json" with { type: "json" }
type Totals = { revenue: number; orders: number }
export default function top({ source }: { source: (name: string) => any }) {
  const per = source("orders").pipe(sumBy(([, o]: [number, any]) => o.customerId, { revenue: ([, o]: [number, any]) => o.amount, orders: () => 1 }))
  return {
    customers: per.pipe(topK((a: Totals, b: Totals) => b.revenue - a.revenue, { limit: limits.top })),
    regions: per.pipe(join(source("customers")), sumBy(regionOf, { orders: ([, [t]]: any) => t.orders })),
  }
}`)},
	}
	s := newScenario(200, 2000)
	eng, err := New(ctx, Options{Sources: scenarioSources, ViewsRoot: views, Store: SQLiteStore(db)})
	must(t, err)
	must(t, eng.Apply(ctx, Batch{Offset: "0", Changes: s.initial()}))
	_, err = eng.Register(ctx, Module{Path: "sales.js"})
	must(t, err)
	_, err = eng.Register(ctx, Module{Path: "top.ts"})
	must(t, err)
	_, err = eng.Register(ctx, Module{ID: "counts", Code: countView})
	must(t, err)
	_, err = eng.Register(ctx, Module{ID: "gone", Code: countView})
	must(t, err)
	must(t, eng.Unregister(ctx, "gone"))
	for range 20 {
		must(t, eng.Apply(ctx, s.batch(40)))
	}
	outs := []string{"sales/top_customers", "sales/revenue_by_region", "top/customers", "top/regions", "counts/byStatus"}
	before := map[string]*Snapshot{}
	for _, o := range outs {
		before[o], err = eng.Snapshot(ctx, o)
		must(t, err)
	}
	must(t, eng.Close())
	if _, err := eng.Snapshot(ctx, outs[0]); err == nil {
		t.Error("Snapshot after Close succeeded")
	}
	if err := eng.Apply(ctx, s.batch(1)); !errors.Is(err, ErrClosed) {
		t.Errorf("Apply after Close: %v", err)
	}

	// The views root is gone: the stored files are enough.
	eng2, err := New(ctx, Options{Sources: scenarioSources, Store: SQLiteStore(db)})
	must(t, err)
	defer eng2.Close()
	if got := eng2.Offset(); got != "20" {
		t.Errorf("offset after restart %q, want 20", got)
	}
	mods := eng2.Modules()
	if len(mods) != 3 {
		t.Errorf("modules after restart: %+v", mods)
	}
	for _, o := range outs {
		after, err := eng2.Snapshot(ctx, o)
		must(t, err)
		if sameRows(before[o].Rows, after.Rows) != nil {
			for i := range min(len(after.Rows), len(before[o].Rows)) {
				if string(before[o].Rows[i].Row) != string(after.Rows[i].Row) {
					t.Errorf("%s row %d: %s vs %s", o, i, before[o].Rows[i].Row, after.Rows[i].Row)
					break
				}
			}
		}
	}
	// It keeps going from the stored state.
	must(t, eng2.Apply(ctx, s.batch(100)))
	sn, err := eng2.Snapshot(ctx, "counts/byStatus")
	must(t, err)
	total := 0
	for _, r := range sn.Rows {
		var v struct{ N int }
		must(t, json.Unmarshal(r.Row, &v))
		total += v.N
	}
	if total != len(s.orders) {
		t.Errorf("%d orders counted after restart, want %d", total, len(s.orders))
	}
}

// sameRows compares rows by content and order, ignoring fractional-index labels, which a
// rebuild assigns afresh.
func sameRows(a, b []Row) error {
	if len(a) != len(b) {
		return fmt.Errorf("%d rows vs %d", len(a), len(b))
	}
	for i := range a {
		if string(a[i].Key) != string(b[i].Key) || string(a[i].Row) != string(b[i].Row) {
			return fmt.Errorf("row %d", i)
		}
	}
	return nil
}

func mustRead(t testing.TB, p string) []byte {
	b, err := os.ReadFile(p)
	must(t, err)
	return b
}

func TestModuleErrors(t *testing.T) {
	ctx := context.Background()
	eng := newTestEngine(t, Options{ViewsRoot: fstest.MapFS{"helper.js": {Data: []byte("export const x = ;")}}})
	cases := []struct {
		name, code, phase, msg string
	}{
		{"syntax", `export default (`, "parse", "module.js:1"},
		{"bad-import", `import { nope } from "ivm"; export default () => ({})`, "link", "nope"},
		{"bare-import", `import x from "lodash"; export default () => ({})`, "load", `"lodash"`},
		{"missing-file", `import x from "./missing.js"; export default () => ({})`, "load", "not found"},
		{"escape", `import x from "../etc.js"; export default () => ({})`, "load", "leaves the views root"},
		{"broken-import", `import { x } from "./helper.js"; export default () => ({})`, "parse", "helper.js:1"},
		{"no-default", `export const x = 1`, "define", "default function"},
		{"throws", `export default () => { throw new Error("boom") }`, "define", "boom"},
		{"eval-throws", `throw new RangeError("at load"); export default () => ({})`, "evaluate", "at load"},
		{"unknown-source", `export default ({ source }) => ({ x: source("nope") })`, "define", "unknown source"},
		{"no-outputs", `export default () => ({})`, "define", "no outputs"},
		{"not-stream", `export default ({ source }) => ({ x: 42 })`, "define", "not a stream"},
		{"bad-name", `export default ({ source }) => ({ "a/b": source("orders") })`, "define", "output name"},
		{"async", `export default async ({ source }) => ({ x: source("orders") })`, "define", "synchronously"},
		{"stack", `export default () => { const f = (n) => f(n + 1) + 1; f(0) }`, "define", "RangeError"},
		{"dynamic-import", `export default ({ source }) => { import("./helper.js"); return { x: source("orders") } }`, "", ""},
		{"ts-error", ``, "transpile", "Expected"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m := Module{ID: strings.ReplaceAll(c.name, "-", "_"), Code: c.code}
			if c.name == "ts-error" {
				m = Module{ID: "ts", Code: "export default (x: number => x", TypeScript: true}
			}
			if c.name == "syntax" {
				m.ID = ""
			}
			_, err := eng.Register(ctx, m)
			if c.phase == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var me *ModuleError
			if !errors.As(err, &me) {
				t.Fatalf("err = %v, want *ModuleError", err)
			}
			if me.Phase != c.phase || !strings.Contains(me.Message, c.msg) {
				t.Fatalf("phase %q, message %q; want %q containing %q", me.Phase, me.Message, c.phase, c.msg)
			}
		})
	}
	// A failed registration leaves nothing behind, and the engine still works.
	if n := len(eng.Modules()); n != 1 { // dynamic-import registered fine
		t.Errorf("%d modules registered, want 1", n)
	}
	_, err := eng.Register(ctx, Module{ID: "ok", Code: countView})
	must(t, err)
	must(t, eng.Apply(ctx, Batch{Changes: []Change{Upsert("orders", `{"id":1,"status":"paid"}`)}}))
	if got := snapshotMap(t, eng, "ok/byStatus"); got[`"paid"`] != `{"n":1}` {
		t.Errorf("snapshot %v", got)
	}
	if _, err := eng.Register(ctx, Module{ID: "ok", Code: countView}); !errors.Is(err, ErrModuleExists) {
		t.Errorf("duplicate register: %v", err)
	}
	if _, err := eng.Replace(ctx, Module{ID: "nope", Code: countView}); !errors.Is(err, ErrUnknownModule) {
		t.Errorf("replace unknown: %v", err)
	}
	if _, err := eng.Register(ctx, Module{Code: `export const id = "x"; ` + countView[strings.Index(countView, "import"):], ID: "y"}); err == nil {
		t.Error("conflicting id export accepted")
	}
}

// failingView fails when it sees an order with status "boom" (throw) or "spin" (loop).
const failingView = `
import { filter, sumBy } from "ivm"
export default ({ source }) => ({
  byStatus: source("orders").pipe(
    filter(([, o]) => {
      if (o.status === "boom") throw new Error("boom in step")
      if (o.status === "spin") for (;;) {}
      return true
    }),
    sumBy(([, o]) => o.status, { n: () => 1 }),
  ),
})`

func TestStepFailureAndTimeout(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []string{"boom", "spin"} {
		t.Run(kind, func(t *testing.T) {
			eng := newTestEngine(t, Options{StepTimeout: 300 * time.Millisecond})
			_, err := eng.Register(ctx, Module{ID: "fragile", Code: failingView})
			must(t, err)
			_, err = eng.Register(ctx, Module{ID: "sturdy", Code: countView})
			must(t, err)
			sub, err := eng.Subscribe("fragile/byStatus", SubscribeOptions{})
			must(t, err)
			must(t, eng.Apply(ctx, Batch{Offset: "1", Changes: []Change{Upsert("orders", `{"id":1,"status":"paid"}`)}}))
			t0 := time.Now()
			// The batch succeeds: a module failure is the module's, not the batch's.
			must(t, eng.Apply(ctx, Batch{Offset: "2", Changes: []Change{Upsert("orders", `{"id":2,"status":"`+kind+`"}`)}}))
			if d := time.Since(t0); kind == "spin" && d > 2*time.Second {
				t.Errorf("timeout took %v", d)
			}
			ev := <-sub.Events()
			if ev.Kind != Changes {
				t.Fatalf("first event %v", ev.Kind)
			}
			ev = <-sub.Events()
			var me *ModuleError
			if ev.Kind != Failed || !errors.As(ev.Err, &me) || me.Phase != "step" {
				t.Fatalf("event %v, err %v", ev.Kind, ev.Err)
			}
			if kind == "spin" && !errors.Is(ev.Err, context.DeadlineExceeded) {
				t.Errorf("err %v, want DeadlineExceeded", ev.Err)
			}
			if kind == "boom" && !strings.Contains(me.Message, "boom in step") {
				t.Errorf("message %q", me.Message)
			}
			if _, ok := <-sub.Events(); ok {
				t.Error("channel open after Failed")
			}
			info, _ := eng.Module("fragile")
			if info.State != StateFailed {
				t.Errorf("state %v", info.State)
			}
			if _, err := eng.Snapshot(ctx, "fragile/byStatus"); !errors.Is(err, ErrUnknownOutput) || !strings.Contains(err.Error(), "failed") {
				t.Errorf("snapshot of failed output: %v", err)
			}
			if _, err := eng.Subscribe("fragile/byStatus", SubscribeOptions{}); err == nil {
				t.Error("subscribed to a failed output")
			}
			// The other module saw both batches and keeps going; so does the VM.
			must(t, eng.Apply(ctx, Batch{Offset: "3", Changes: []Change{Upsert("orders", `{"id":3,"status":"paid"}`)}}))
			if got := snapshotMap(t, eng, "sturdy/byStatus"); got[`"paid"`] != `{"n":2}` || got[`"`+kind+`"`] != `{"n":1}` {
				t.Errorf("sturdy: %v", got)
			}
			// A failed module can be registered again; it hydrates from the current rows.
			must(t, eng.Apply(ctx, Batch{Changes: []Change{Delete("orders", "2")}}))
			_, err = eng.Register(ctx, Module{ID: "fragile", Code: failingView})
			must(t, err)
			if got := snapshotMap(t, eng, "fragile/byStatus"); got[`"paid"`] != `{"n":2}` {
				t.Errorf("re-registered: %v", got)
			}
			st := eng.Stats()
			if st.Modules["fragile"].State != StateLive || st.Modules["fragile"].Version != 2 {
				t.Errorf("stats %+v", st.Modules["fragile"])
			}
		})
	}
}

func TestRegisterTimeoutAndReplaceFailure(t *testing.T) {
	ctx := context.Background()
	eng := newTestEngine(t, Options{RegisterTimeout: 200 * time.Millisecond})
	must(t, eng.Apply(ctx, Batch{Changes: []Change{
		Upsert("orders", `{"id":1,"status":"paid"}`), Upsert("orders", `{"id":2,"status":"spin"}`),
	}}))
	_, err := eng.Register(ctx, Module{ID: "slow", Code: failingView})
	var me *ModuleError
	if !errors.As(err, &me) || me.Phase != "hydrate" || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v", err)
	}
	// The Register context bounds hydration too.
	cctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	eng2 := newTestEngine(t, Options{})
	must(t, eng2.Apply(ctx, Batch{Changes: []Change{Upsert("orders", `{"id":2,"status":"spin"}`)}}))
	if _, err := eng2.Register(cctx, Module{ID: "slow", Code: failingView}); err == nil {
		t.Fatal("no error")
	}

	// A replacement that fails leaves the old version running.
	_, err = eng.Register(ctx, Module{ID: "v", Code: countView})
	must(t, err)
	sub, err := eng.Subscribe("v/byStatus", SubscribeOptions{})
	must(t, err)
	if _, err := eng.Replace(ctx, Module{ID: "v", Code: failingView}); err == nil {
		t.Fatal("replacement with a spinning hydrate succeeded")
	}
	info, _ := eng.Module("v")
	if info.State != StateLive || info.Version != 1 {
		t.Errorf("after failed replace: %+v", info)
	}
	must(t, eng.Apply(ctx, Batch{Changes: []Change{Upsert("orders", `{"id":3,"status":"paid"}`)}}))
	if ev := <-sub.Events(); ev.Kind != Changes {
		t.Errorf("event %v", ev.Kind)
	}
	// A replacement that drops an output closes its subscribers.
	_, err = eng.Replace(ctx, Module{ID: "v", Code: `export default ({ source }) => ({ other: source("orders") })`})
	must(t, err)
	if ev := <-sub.Events(); ev.Kind != Closed {
		t.Errorf("event %v, want Closed", ev.Kind)
	}
}

func TestBackpressure(t *testing.T) {
	ctx := context.Background()
	eng := newTestEngine(t, Options{})
	_, err := eng.Register(ctx, Module{ID: "c", Code: countView})
	must(t, err)
	slow, err := eng.Subscribe("c/byStatus", SubscribeOptions{Buffer: 2})
	must(t, err)
	fast, err := eng.Subscribe("c/byStatus", SubscribeOptions{Buffer: 100})
	must(t, err)
	for i := range 5 {
		must(t, eng.Apply(ctx, Batch{Offset: strconv.Itoa(i), Changes: []Change{Upsert("orders", fmt.Sprintf(`{"id":%d,"status":"s%d"}`, i, i))}}))
	}
	var kinds []EventKind
	for ev := range slow.Events() {
		kinds = append(kinds, ev.Kind)
	}
	if fmt.Sprint(kinds) != "[changes changes resync]" {
		t.Errorf("slow subscriber got %v", kinds)
	}
	if n := len(fast.Events()); n != 5 {
		t.Errorf("fast subscriber has %d events, want 5", n)
	}
	fast.Close()
	fast.Close() // idempotent
	n := 0
	for range fast.Events() { // queued events stay readable after Close
		n++
	}
	if n != 5 {
		t.Errorf("%d events after Close, want 5", n)
	}
	// Closing the engine closes subscribers with Closed.
	sub, err := eng.Subscribe("c/byStatus", SubscribeOptions{Snapshot: true})
	must(t, err)
	if ev := <-sub.Events(); ev.Kind != Reset || len(ev.Rows) != 5 {
		t.Errorf("snapshot event %v with %d rows", ev.Kind, len(ev.Rows))
	}
	must(t, eng.Close())
	if ev := <-sub.Events(); ev.Kind != Closed {
		t.Errorf("event %v, want Closed", ev.Kind)
	}
	if _, err := eng.Subscribe("c/byStatus", SubscribeOptions{}); !errors.Is(err, ErrClosed) {
		t.Errorf("subscribe after close: %v", err)
	}
}

func TestKeyedOutputViolation(t *testing.T) {
	ctx := context.Background()
	eng := newTestEngine(t, Options{})
	must(t, eng.Apply(ctx, Batch{Changes: []Change{Upsert("orders", `{"id":1,"status":"a"}`), Upsert("orders", `{"id":2,"status":"a"}`)}}))
	_, err := eng.Register(ctx, Module{ID: "dup", Code: `
import { rekey } from "ivm"
export default ({ source }) => ({ byStatus: source("orders").pipe(rekey((o) => o.status)) })`})
	if err == nil || !strings.Contains(err.Error(), "share the key") {
		t.Fatalf("err %v", err)
	}
	_, err = eng.Register(ctx, Module{ID: "bare", Code: `
import { map } from "ivm"
export default ({ source }) => ({ x: source("orders").pipe(map(([, o]) => o)) })`})
	if err == nil || !strings.Contains(err.Error(), "[key, row] pairs") {
		t.Fatalf("err %v", err)
	}
}

func TestConsoleAndPanicRecovery(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var logs []string
	h := handlerFunc(func(r slog.Record) {
		if strings.Contains(r.Message, "panic please") {
			panic("handler panicked")
		}
		mu.Lock()
		logs = append(logs, r.Level.String()+" "+r.Message)
		mu.Unlock()
	})
	eng := newTestEngine(t, Options{Logger: slog.New(h)})
	_, err := eng.Register(ctx, Module{ID: "talk", Code: `
export default ({ source }) => {
  console.log("hello", { a: 1 }, [2])
  console.warn("careful")
  return { o: source("orders") }
}`})
	must(t, err)
	mu.Lock()
	got := strings.Join(logs, "|")
	mu.Unlock()
	if !strings.Contains(got, `INFO hello {"a":1} [2]`) || !strings.Contains(got, "WARN careful") {
		t.Errorf("logs %q", got)
	}
	// A Go panic in a host function surfaces as a JavaScript exception, which the view can
	// catch, instead of unwinding the engine.
	_, err = eng.Register(ctx, Module{ID: "panics", Code: `
export default ({ source }) => {
  let caught = ""
  try { console.log("panic please") } catch (e) { caught = String(e) }
  if (!caught.includes("handler panicked")) throw new Error("not caught: " + caught)
  console.log("panic please")
}`})
	if err == nil || !strings.Contains(err.Error(), "handler panicked") {
		t.Fatalf("err %v", err)
	}
	must(t, eng.Apply(ctx, Batch{Changes: []Change{Upsert("orders", `{"id":1}`)}}))
}

type handlerFunc func(slog.Record)

func (h handlerFunc) Enabled(context.Context, slog.Level) bool      { return true }
func (h handlerFunc) Handle(_ context.Context, r slog.Record) error { h(r); return nil }
func (h handlerFunc) WithAttrs([]slog.Attr) slog.Handler            { return h }
func (h handlerFunc) WithGroup(string) slog.Handler                 { return h }

func TestDeterminism(t *testing.T) {
	ctx := context.Background()
	eng := newTestEngine(t, Options{})
	_, err := eng.Register(ctx, Module{ID: "d", Code: `
import { map } from "ivm"
export default ({ source }) => ({ o: source("orders").pipe(map(([k, o]) => [k, { now: Date.now(), r: Math.random() }])) })`})
	must(t, err)
	must(t, eng.Apply(ctx, Batch{Changes: []Change{Upsert("orders", `{"id":1}`)}}))
	got := snapshotMap(t, eng, "d/o")["1"]
	if !strings.HasPrefix(got, `{"now":0,"r":`) {
		t.Errorf("row %s", got)
	}
}

// TestConcurrentEngines runs engines in parallel (run with -race): each has its own VM.
func TestConcurrentEngines(t *testing.T) {
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s := newScenario(100+i, 1000)
			eng, err := New(ctx, Options{Sources: scenarioSources, ViewsRoot: os.DirFS("testdata/views")})
			if err != nil {
				t.Error(err)
				return
			}
			defer eng.Close()
			if err := eng.Apply(ctx, Batch{Changes: s.initial()}); err != nil {
				t.Error(err)
				return
			}
			if _, err := eng.Register(ctx, Module{ID: "s", Path: "scenario/sumby.js"}); err != nil {
				t.Error(err)
				return
			}
			sub, _ := eng.Subscribe("s/top10", SubscribeOptions{Buffer: 1000})
			var readers sync.WaitGroup
			readers.Add(1)
			go func() {
				defer readers.Done()
				for range sub.Events() {
				}
			}()
			for range 20 {
				if err := eng.Apply(ctx, s.batch(20)); err != nil {
					t.Error(err)
					return
				}
				eng.Stats()
				eng.Snapshot(ctx, "s/byRegion")
			}
			s.check(t, eng, "s")
			eng.Close()
			readers.Wait()
		}()
	}
	wg.Wait()
}

func TestContextCancelBeforeStart(t *testing.T) {
	eng := newTestEngine(t, Options{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := eng.Apply(ctx, Batch{Changes: []Change{Upsert("orders", `{"id":1}`)}}); !errors.Is(err, context.Canceled) {
		t.Errorf("err %v", err)
	}
	if st := eng.Stats(); st.Sources["orders"] != 0 {
		t.Errorf("a cancelled batch was applied: %v", st.Sources)
	}
}
