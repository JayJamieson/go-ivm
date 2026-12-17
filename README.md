# go-ivm

Live, incrementally maintained views over changing data, for Go.

go-ivm embeds TanStack's [`@tanstack/db-ivm`](https://github.com/TanStack/db) differential
dataflow engine and runs it on [ekuma](https://github.com/hajimehoshi/ekuma), a pure-Go
JavaScript interpreter. There is no Node.js, no cgo and no JIT.

- **Sources** are declared in Go.
- **Views** are small JavaScript (or TypeScript) modules.
- **Changes** go in as batches. Every view updates in time proportional to the change, not to
  the data.
- **Outputs** come back as keyed rows that you can snapshot or subscribe to.

```
changes ──► Apply ──► SQLite (rows + offset, one tx)
                 └──► VM: source rows ──► module graphs (db-ivm) ──► output diffs
                                                                        │
             Snapshot / Subscribe ◄── Go: materialized outputs ◄────────┘
```

## Quickstart

```go
import ivm "github.com/jay/go-ivm"

eng, err := ivm.New(ctx, ivm.Options{
    Sources:     []ivm.Source{{Name: "orders", Key: "id"}, {Name: "customers", Key: "id"}},
    ViewsRoot:   os.DirFS("views"),
    Store:       ivm.SQLiteStore("state.db"), // optional: persist sources and modules
    StepTimeout: 200 * time.Millisecond,
})
defer eng.Close()

// Resume your change stream from here (a restart rebuilds every view from the store).
offset := eng.Offset()

info, err := eng.Register(ctx, ivm.Module{Path: "sales.js"}) // returns once hydrated

err = eng.Apply(ctx, ivm.Batch{Offset: "0/16B3748", Changes: []ivm.Change{
    ivm.Upsert("orders", orderJSON), // JSON text or any marshalable value
    ivm.Delete("orders", "42"),      // the key's string form
}})

snap, err := eng.Snapshot(ctx, "sales/top_customers") // snap.Rows: Key, Row, Index

sub, err := eng.Subscribe("sales/revenue_by_region", ivm.SubscribeOptions{Buffer: 64, Snapshot: true})
for ev := range sub.Events() {
    switch ev.Kind {
    case ivm.Reset:   // ev.Rows is the whole output (first event, and after a Replace)
    case ivm.Changes: // ev.Changes: Op (upsert/delete), Key, Row, Index; tagged ev.Offset
    case ivm.Resync:  // you fell behind and were detached: subscribe again
    case ivm.Failed:  // the module failed (ev.Err)
    case ivm.Closed:  // the output went away
    }
}

_, err = eng.Replace(ctx, ivm.Module{ID: "sales", Path: "sales_v2.js"}) // hot swap
err = eng.Unregister(ctx, "sales")
fmt.Printf("%+v\n", eng.Stats()) // rows per source, step times, output sizes, heap
```

`views/sales.js`:

```js
import { filter, join, sumBy, topK } from "ivm"

export const id = "sales" // optional; defaults to the file name

export default function sales({ source }) {
  const orders = source("orders")       // [orderId, order]
  const customers = source("customers") // [customerId, customer]
  const perCustomer = orders.pipe(
    filter(([, o]) => o.status !== "cancelled"),
    sumBy(([, o]) => o.customerId, { revenue: ([, o]) => o.amount, orders: () => 1 }),
  ) // [customerId, { revenue, orders }]
  return {
    top_customers: perCustomer.pipe(topK((a, b) => b.revenue - a.revenue, { limit: 10 })),
    revenue_by_region: perCustomer.pipe(
      join(customers), // [customerId, [totals, customer]]
      sumBy(([, [, c]]) => c.region, { revenue: ([, [t]]) => t.revenue, orders: ([, [t]]) => t.orders }),
    ),
  }
}
```

The output names are `sales/top_customers` and `sales/revenue_by_region`. A runnable version
is in [`example_test.go`](example_test.go).

## Writing views

A view module is an ES module. Its default export receives `{ source }` and returns an object
of named output streams. It runs **once**, at registration, to build the graph. After that,
only the functions you passed to the operators run, once per change.

**The `ivm` module** (types in [`ivm.d.ts`](ivm.d.ts)):

| Export | What it does |
| --- | --- |
| `map`, `filter`, `concat`, `consolidate`, `distinct`, `reduce`, `groupBy`, `groupByOperators`, `tap` | db-ivm, unchanged |
| `join(other, type = "inner")` | joins on the key; `left`, `right`, `full` and `anti` too |
| `topK(compare, { limit, offset })` | the top rows over all keys (db-ivm `topKWithFractionalIndex`) |
| `groupedTopK(compare, { groupKeyFn, limit, offset })` | a top-K window per group |
| `orderBy(valueFn, { comparator, limit, offset })`, `groupedOrderBy` | ordered windows |
| `sumBy(keyFn, fields)` | running totals per group: `[groupKey, { field: total }]` |
| `rekey(fn)` | `[k, v]` → `[fn(v), v]` |

`topK`, `groupedTopK`, `orderBy` and `groupedOrderBy` produce **ordered outputs**. Each row
carries a fractional index (`Row.Index`), and snapshots sort by it. The labels are not stable
across restarts or replacements, but the order they define is.

### Rules

- **Outputs are keyed `[key, row]`.** The key is a string or a number, and holds one row
  after each batch. The engine materializes outputs by key, so Go sees upserts and deletes.
  A violation fails the module, with a message naming the output and key.
- **Rows must be JSON-serializable.** They cross into Go as JSON, once per batch.
- **Views must be pure and deterministic.** That rules out timers, I/O, `Math.random` and
  `Date.now`. Views have no timers or I/O to call. `Date.now()` is frozen at 0, and
  `Math.random()` is seeded, so a slip stays reproducible.
- **Views must not mutate rows.** Every module shares the same source row objects.
- **Imports** are limited to `"ivm"`, relative files under the views root, and JSON
  (`import cfg from "./cfg.json" with { type: "json" }`).
- **TypeScript is optional.** Files ending in `.ts`/`.mts` (or `Module.TypeScript`) have
  their types stripped in-process. Point your editor at `ivm.d.ts`.
- `console.log` and friends go to `Options.Logger`.

### Making views fast

ekuma interprets JavaScript. Function calls cost 30–60 ns, and object allocation is slow.
Shape the graph so per-change work stays small:

1. **Key by id.** Sources are `[id, row]`. Join on keys, and keep tuples as
   `[key, [id, row]]` when re-keying many rows to one key: db-ivm indexes tuple values by
   their first element instead of hashing whole rows. Hashing a row costs ~48 µs on ekuma.
2. **Prefer `sumBy` over `groupBy`.**
   - `groupBy` stores every input row and rescans the whole group on each change: O(group)
     per change.
   - `sumBy` keeps one exact running total per group: O(groups) memory and O(1) per change.
     Its totals never drift and don't depend on the order of changes.
   - `sumBy` handles sums and counts. Derive averages from a sum and a count.
3. **Aggregate before joining.** Reduce 100k orders to 10k per-customer totals, then join
   the totals to customers. Don't join 100k orders and then aggregate.
4. **Share intermediates within a module.** One module can return several outputs built from
   the same stream (like `perCustomer` above). Separate modules can't share operators.
5. **Batch.** The cost is mostly per batch and per module, not per row. Producers should
   batch for 50–250 ms or a few hundred rows.

## Engine semantics

- **One engine is one VM on one goroutine.** All methods are safe for concurrent use. Work
  that touches the VM is queued; `Snapshot`, `Subscribe`, `Stats`, `Offset` and `Modules`
  read Go-side state and never wait behind a hydrate. For parallelism, run several engines
  (for example one per tenant).
- **`Apply` is one atomic step:**
  1. validate and key the rows (in Go);
  2. commit the rows and offset in one SQLite transaction;
  3. update the source rows (an upsert becomes retract-old plus insert-new; a delete is a
     retraction);
  4. step each module that reads a changed source, under `StepTimeout`;
  5. update the outputs;
  6. queue one event per changed output, tagged with the batch's offset.

  An invalid batch is rejected whole. Once committed, a batch completes even if the context
  is cancelled.
- **Failures are per module.** A module that throws, or exceeds `StepTimeout`, becomes
  `failed`. Its subscribers get `Failed`, and the other modules continue. Register it again
  (or `Replace` it) to bring it back. Errors loading or defining a module are
  `*ivm.ModuleError`, with a `Phase`: load, transpile, parse, link, evaluate, define, hydrate,
  step or persist.
- **Backpressure.** Slow subscribers never block `Apply`. A subscriber whose buffer is full
  gets `Resync` and is detached. It then subscribes again with `Snapshot: true`, which
  delivers snapshot plus changes atomically.
- **Lifecycle.** Modules move `hydrating → live → replacing / failed → closed`.
  - `Register` works the same at startup and at runtime. It hydrates the module from all
    current rows between batches.
  - `Replace` hydrates the new version beside the old one and swaps them between batches.
    Subscribers get one `Reset` with the new rows. If the new version fails, the old one
    keeps running.
  - `Unregister` sends subscribers `Closed`.
- **Persistence.** With a `Store`, the engine persists sources (current row per key), the
  offset and the module registry (every file each module loaded), but never views.
  - `New` reloads the rows, re-registers the modules (hydrating them) and exposes
    `Offset()`, so the caller resumes its change stream there.
  - Rebuilt outputs hold the same rows in the same order. Fractional-index labels change,
    so subscribers resume with `Reset` plus a snapshot.
  - Without a store, the caller re-feeds a snapshot of its sources.
  - `SQLiteStore` is pure Go (modernc.org/sqlite). `Store` is an interface if you need
    another backend.

## Performance

Measured on an AMD Ryzen 5 3400G (Go 1.27.4, ekuma v0.5.2) with the research harness's
scenario:

- **Data:** 10k customers and 100k orders.
- **Change mix:** 70% order updates, 25% new orders and 5% new customers.
- **Views:** revenue per region, the top 10 customers, and orders per status.

Latency is measured end to end through `Apply` (validation, JSON, source store, graph and
outputs), one change per batch. Every view is checked against a from-scratch recomputation.

| Pipeline ([`testdata/views/scenario`](testdata/views/scenario)) | Hydrate | p50 / p99 per change | 500-change batches | Views heap |
| --- | --- | --- | --- | --- |
| `groupby.js`: join orders, then `groupBy` | 9.3 s | 15.4 / 53.9 ms | 2,211 changes/s | 131 MB |
| `groupby_keyed.js`: the same, joining `[id, row]` tuples | 5.4 s | 15.1 / 53.2 ms | 2,356 changes/s | 132 MB |
| **`sumby.js`: `sumBy`, aggregate before join** | **0.47 s** | **0.19 / 0.25 ms** | **16,092 changes/s** | **15 MB** |

Persistence:

| Measure | Result |
| --- | --- |
| Restart from SQLite (111k rows) to views ready | 0.88 s |
| Initial bulk load (111k rows, one batch) | 0.81 s |
| Persist and apply a 500-change batch | 52 ms |

To reproduce, run:

```
go test -run '^$' -bench 'Scenario|Restart' -benchtime 1x
```

`IVM_BENCH_CUSTOMERS` and `IVM_BENCH_ORDERS` scale the data.

## Limits and operations

- **Memory.** ekuma has no per-VM memory limit and no accounting; one script reached 2.6 GB
  in 5 s. `Stats().HeapAlloc` reports the process heap. Bound memory per process with
  `GOMEMLIMIT` or a cgroup, and size engines per process accordingly.
- **Timeouts.** A context deadline stops JavaScript within about 0.3 s, so `StepTimeout`
  (default 5 s) and `RegisterTimeout` are enforceable. Stack overflow surfaces as a
  `RangeError`.
- **Panics.** Go panics in host functions become JavaScript exceptions, and the engine
  recovers panics at every request boundary.
- **Trust.** View modules are trusted code in v1. The sandbox limits imports and host
  facilities, but it does not isolate a hostile module's CPU or memory beyond the timeouts.

## Repository layout

| Path | What |
| --- | --- |
| `*.go` | the `ivm` package: engine, VM host and module loader, outputs, SQLite store |
| `bundle/ivm.js` | the embedded runtime (generated; committed so `go build` needs no Node) |
| `js/` | its source: `src/runtime.js` (source store, graphs, the `ivm` module), `src/sumBy.js`, `build.mjs` |
| `ivm.d.ts` | types for view authors |
| `testdata/views` | example and scenario views |
| [`DECISIONS.md`](DECISIONS.md) | design decisions and changes from the original spec |

To rebuild the bundle after changing `js/src`, run:

```
cd js && npm ci --ignore-scripts && node build.mjs
```

The versions are pinned in `package-lock.json`: `@tanstack/db-ivm` 1.0.0-rc.1.7 and esbuild
0.25.12.

Tests: `go test ./...` (add `-race` for the concurrency tests).
