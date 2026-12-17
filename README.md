# go-ivm

go-ivm keeps live views over changing data in Go. You declare your sources in Go and write
each view as a small JavaScript (or TypeScript) module. When changes come in, every view is
updated incrementally rather than recomputed.

Under the hood it runs TanStack's [`@tanstack/db-ivm`](https://github.com/TanStack/db)
differential dataflow engine on [ekuma](https://github.com/hajimehoshi/ekuma), a JavaScript
interpreter written in Go. There's no Node.js and no cgo.

```
go get github.com/JayJamieson/go-ivm
```

## Example

A view module returns named outputs. Each output is a stream of `[key, row]` pairs.

```js
// views/sales.js
import { filter, join, sumBy, topK } from "ivm"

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
      sumBy(([, [, c]]) => c.region, { revenue: ([, [t]]) => t.revenue }),
    ),
  }
}
```

On the Go side:

```go
eng, err := ivm.New(ctx, ivm.Options{
	Sources:   []ivm.Source{{Name: "orders", Key: "id"}, {Name: "customers", Key: "id"}},
	ViewsRoot: os.DirFS("views"),
	Store:     ivm.SQLiteStore("state.db"), // optional
})
if err != nil {
	return err
}
defer eng.Close()

// Returns once the module has been loaded with the current data.
_, err = eng.Register(ctx, ivm.Module{Path: "sales.js"})

err = eng.Apply(ctx, ivm.Batch{
	Offset: "0/16B3748", // your position in the change stream
	Changes: []ivm.Change{
		ivm.Upsert("orders", `{"id": 1, "customerId": 7, "status": "paid", "amount": 30}`),
		ivm.Delete("orders", "42"),
	},
})

snap, err := eng.Snapshot(ctx, "sales/top_customers")
for _, r := range snap.Rows {
	fmt.Println(string(r.Key), string(r.Row))
}
```

Outputs are named `<module>/<output>`. To follow changes instead of polling:

```go
sub, err := eng.Subscribe("sales/revenue_by_region", ivm.SubscribeOptions{Snapshot: true})
defer sub.Close()

for ev := range sub.Events() {
	switch ev.Kind {
	case ivm.Reset:
		// ev.Rows is the full output. Sent first, and again after the module is replaced.
	case ivm.Changes:
		// ev.Changes holds upserts and deletes from one batch, tagged with ev.Offset.
	case ivm.Resync:
		// The subscriber fell behind and was dropped. Subscribe again.
	case ivm.Failed, ivm.Closed:
		// The module failed (see ev.Err) or the output is gone.
	}
}
```

There's a runnable version in [example_test.go](example_test.go).

## Writing views

The default export runs once, when the module is registered, to build the dataflow graph.
After that only the functions passed to operators run, once per change.

The `ivm` module exports:

- db-ivm's `map`, `filter`, `concat`, `consolidate`, `distinct`, `reduce`, `groupBy`,
  `groupByOperators` and `tap`, unchanged
- `join(other, type)`, where `type` defaults to `"inner"`
- `topK(compare, { limit, offset })` and `groupedTopK(compare, { groupKeyFn, limit, offset })`
- `orderBy(valueFn, opts)` and `groupedOrderBy(valueFn, opts)`
- `sumBy(keyFn, fields)`, for running totals per group
- `rekey(fn)`, which turns `[k, v]` into `[fn(v), v]`

Types are in [ivm.d.ts](ivm.d.ts).

`topK`, `groupedTopK`, `orderBy` and `groupedOrderBy` produce ordered outputs. Their rows
carry a fractional index in `Row.Index`, and snapshots come back sorted by it. The labels
change after a restart or a replace, but the order doesn't.

A few rules:

- Outputs have to be `[key, row]` pairs with string or number keys, and one row per key.
  Breaking this fails the module with an error that names the output and key.
- Rows have to be JSON-serializable.
- Views should be pure. They have no timers or I/O, `Date.now()` always returns 0 and
  `Math.random()` is seeded, so a stray call is at least repeatable.
- Don't mutate rows. All modules share the same row objects.
- Imports are limited to `"ivm"`, relative files under `ViewsRoot` and JSON files.
- `.ts` files get their types stripped. Set `Module.TypeScript` for inline TypeScript.
- `console.log` and friends go to `Options.Logger`.

### Keeping views fast

ekuma is an interpreter, so function calls and allocations are expensive compared to V8.
What matters most:

- **Key by id.** If you rekey lots of rows onto one key before a join, keep the tuple as
  `[key, [id, row]]`. db-ivm indexes it by the id. Otherwise it hashes the whole row, which
  takes around 48µs per row on ekuma.
- **Use `sumBy` instead of `groupBy` for sums and counts.** `groupBy` stores every input row
  and rescans the whole group on each change. `sumBy` keeps one running total per group.
- **Aggregate before you join.** Joining 10k per-customer totals to customers is much
  cheaper than joining 100k orders and aggregating afterwards.
- **Share work inside a module.** One module can return several outputs built from the same
  intermediate stream. Separate modules can't share anything except source rows.
- **Batch your changes.** Most of the cost is per batch, so aim for batches of 50-250ms or a
  few hundred rows.

`sumBy` totals are exact sums, rounded once on output. A plain running sum drifts over time
(69051.64 turns into 69051.64000000007), and then a view rebuilt after a restart wouldn't
match the one it replaced.

## How it works

Each `Engine` is one ekuma VM running on its own goroutine. All methods are safe to call
from any goroutine. Anything that needs the VM gets queued, while `Snapshot`, `Subscribe`,
`Stats` and `Offset` read state kept on the Go side and never wait. If you need parallelism,
run more engines, e.g. one per tenant.

`Apply` handles one batch at a time:

1. Validate the rows and pull out their keys.
2. Write the rows and the offset to the store in one transaction.
3. Update the source rows in the VM. An upsert becomes "retract the old row, insert the new
   one", and a delete is a retraction.
4. Step each module that reads a changed source, with `StepTimeout` as the limit.
5. Update the materialized outputs and send one event per changed output.

A batch with any invalid change is rejected as a whole. Once a batch is committed, it runs
to the end even if the context is cancelled.

If a module throws or runs past `StepTimeout`, only that module fails. Its subscribers get
`Failed` and everything else carries on. Register it again to bring it back. Load and
definition errors come back as `*ivm.ModuleError`, which records the phase that failed.

`Replace` loads the new version next to the old one and swaps them between batches.
Subscribers get a single `Reset` with the new rows. If the new version fails, the old one
keeps running.

Subscribers never slow down `Apply`. When a subscriber's buffer fills up, it gets `Resync`
and is dropped. Subscribing again with `Snapshot: true` gets the current rows and the
changes after them, with no gap.

### Persistence

With a `Store`, the engine saves:

- the source rows;
- the stream offset;
- the registered modules, including every file they imported.

Views aren't saved. On startup, `New` reloads the rows and registers the saved modules again,
which rebuilds every view. Then `Offset()` tells you where to resume your change stream.
The rebuilt views have the same rows in the same order. Fractional-index labels are new,
which is why subscribers start over from a `Reset`.

`SQLiteStore` uses the pure-Go modernc.org/sqlite driver in WAL mode. `Store` is an
interface, so you can plug in something else. Without a store, everything stays in memory
and you have to feed your sources in again after a restart.

## Performance

These numbers come from the scenario benchmark on a Ryzen 5 3400G with Go 1.27.4 and ekuma
v0.5.2. The data is 10k customers and 100k orders. The changes are 70% order updates, 25%
new orders and 5% new customers.

Per-change latency is timed around `Apply` with one change per batch, so it includes
validation and JSON encoding. The views are checked against a full recomputation at the end.

| Views | Load | p50 / p99 per change | 500-change batches | Heap |
| --- | --- | --- | --- | --- |
| join, then `groupBy` | 9.3s | 15.4 / 53.9ms | 2,211 changes/s | 131MB |
| same, joining `[id, row]` tuples | 5.4s | 15.1 / 53.2ms | 2,356 changes/s | 132MB |
| `sumBy`, aggregated before the join | 0.47s | 0.19 / 0.25ms | 16,092 changes/s | 15MB |

Restarting from SQLite with 111k rows takes 0.88s until the views are ready. Writing and
applying a batch of 500 changes takes 52ms.

The views are in [testdata/views/scenario](testdata/views/scenario). To run the benchmarks:

```
go test -run '^$' -bench 'Scenario|Restart' -benchtime 1x
```

## Limits

- ekuma has no per-VM memory limit or accounting. `Stats().HeapAlloc` is the process heap,
  so limit memory per process with `GOMEMLIMIT` or a cgroup.
- A context deadline stops running JavaScript within about 0.3s. That's what enforces
  `StepTimeout` (5s by default) and `RegisterTimeout`.
- View code is trusted. Imports and host access are limited, but the timeouts are the only
  limit on CPU and memory.

## Development

`bundle/ivm.js` is generated from `js/` and committed, so `go build` doesn't need Node. After
changing anything in `js/src`, rebuild it:

```
cd js && npm ci --ignore-scripts && node build.mjs
```

Run the tests with `go test ./...`, adding `-race` for the concurrency tests.
[DECISIONS.md](DECISIONS.md) explains the design choices.
