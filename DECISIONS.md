# Decisions

These are the choices made while building go-ivm. Some answer the open questions in the
design handoff. Others change the spec where implementing it showed something better. Each
entry gives the decision, then why.

## Open questions, resolved

### 1. Runtime hydration runs in place, between batches

`Register` and `Replace` hydrate on the engine goroutine. A batch that arrives meanwhile
waits; reads do not.

- **A scratch engine can't hand over a graph.** ekuma values belong to their VM, so a graph
  built in one VM can't move to another. Hydrating elsewhere would cost a second copy of
  every source row, and the graph would still have to be built in the target VM.
- **Hydrating in slices is possible, but not worth it in v1.** It would feed source rows in
  chunks between batches, and forward a batch's diffs only for keys already sent. That
  needs a partially-hydrated state, per-key bookkeeping and a third timeout. With the
  recommended pipeline shape, hydrating 110k rows takes about 0.5 s (see the README), so the
  stall is short.
- **Mitigations:**
  - Outputs are materialized in Go (decision 6), so `Snapshot`, `Subscribe`, `Stats`,
    `Offset` and `Modules` never wait for the engine goroutine, even during a long hydrate.
  - `RegisterTimeout` and the `Register` context bound the stall.
- **Revisit if** a deployment hydrates for seconds while needing sub-second batch latency. In
  that case, hydrate in slices, as sketched above.

### 2. Graphs don't share streams; modules share source rows

- db-ivm closes a graph at `finalize()`, so operators can't be added to another module's
  graph. Each module therefore owns its graph and its indexes.
- What is shared: the **source store** holds one `[key, row]` tuple per row, and every
  graph receives that same tuple object.
  - Nothing is copied per module.
  - A retraction reuses the stored tuple, so db-ivm's indexes match it cheaply.
- Views that need a shared intermediate (for example a per-customer total feeding several
  outputs) should be **one module with several outputs**. They then share one graph.

### 3. JSON at the boundary stays; snapshots don't cross it

- Outputs live in Go maps, so `Snapshot` is a Go copy and sort: it never touches the VM.
- Only changes cross the boundary: one `JSON.stringify` per module per batch, and one
  `JSON.parse` per batch for the input.
- Hydrating a module with a huge output crosses once, as one string. That's fine at the tested
  sizes. Chunked hydration output is a contained change if it ever isn't.
- There is no streaming snapshot API in v1. `Snapshot` returns a slice, and
  `SubscribeOptions{Snapshot: true}` gives snapshot plus changes atomically.

### 4. Outputs don't declare schemas

- Rows are opaque JSON for Go to decode as it likes.
- The engine enforces the contract that it needs, and fails the module with a message that
  names the output and key when it is broken:
  - every output element is a `[key, row]` pair;
  - the key is a string or a number;
  - each key holds exactly one row after every batch.
- Schemas could come later as an optional `export const schemas`, without breaking modules.

### 5. ekuma v0.5.2

- It is the current release, and every prototype was validated on it.
- v0.6.0-alpha would bring API churn and no feature that go-ivm needs.

## Changes to the spec

### 6. Outputs are materialized in Go, not in the VM

The spec had the VM own the materialized outputs. Here, JavaScript only collects each batch's
output diffs, as `[output, key, multiplicity, index, row]`. Go consolidates them per key and
keeps the current rows. This has several benefits:

- Reads never wait for the engine goroutine (decision 1).
- Go maps of byte slices are far cheaper than JavaScript objects on an interpreter.
- Consolidation compares rows by their JSON text. If a retraction serializes a row with its
  properties in another order, the engine falls back to a canonical form before declaring a
  violation.

### 7. Go owns durability and key extraction; there is no JavaScript SQLite binding

- `Apply` validates each row and extracts its key in Go, without decoding the rest of the row.
- It commits rows plus offset in one SQLite transaction (WAL, `synchronous=NORMAL`) **before**
  the VM sees the batch.
- If the commit fails, nothing changed. Once it succeeds, the batch always reaches the VM: a
  cancelled context no longer stops it.
- If the VM's source store ever fails to apply a committed batch, the engine marks itself
  `ErrBroken`. Reopening it rebuilds from the store.
- On start, Go streams rows into the VM in chunks of 20k per host call.
- This means the JavaScript-facing SQLite binding from the prototypes is not needed.

### 8. The host is minimal: console only

- Views get `console`. They get no timers, no fs and no network, so purity is enforced by
  what is absent.
- `Date.now()` is frozen at the epoch, and `Math.random()` is seeded. An accidental use is
  wrong, but it stays reproducible across rebuilds.
- `File`/`Blob` are not added: db-ivm guards its one use with `typeof File`, and only its test
  suite needed them.
- The bundle has no Node shims or injects, which saves the ~65 ms parse they cost.
- The bundle is parsed once per process (`ParseUnboundScript`) and bound per VM.

### 9. `sumBy` totals are exact

The spec asked for running totals in O(groups) memory and O(1) per change. A plain `+=` drifts
(69051.64 becomes 69051.64000000007). Worse, a view rebuilt on restart then differs from the
live one, which broke "restart rebuilds identical views".

- Each total is kept as Shewchuk partials (the algorithm behind Python's `math.fsum`) and
  emitted correctly rounded.
- The result is then a function of the current rows alone, not of the order of changes.
  Totals never drift, and restarts are bit-identical.
- Cost: one or two extra float operations per field per change. Measured on the scenario,
  hydration and per-change time stayed at or below the research numbers.
- A field that yields a non-finite number throws, and the throw names the field.

### 10. The registry persists every file a module loaded

The spec persisted each module's "ID, code and options". go-ivm persists the entry file and
every file it imported relatively, as they were at registration.

- A restart rebuilds exactly what was registered, even if `ViewsRoot` changed or is gone.
- New code is deployed with `Replace`.

### 11. Keys

- `Source.Key` names one top-level field. Its value must be a string or a number.
- Rows are identified by the key's **string form**, as JavaScript's `String()` gives it.
  `Delete("orders", "42")` deletes the row whose `id` is the number `42`.
- Streams carry the key's native value, so numeric keys join numeric foreign keys.

### 12. Subscriptions

- `Subscribe` returns an error for an output that isn't live; the spec's sketch had no error
  return.
- `SubscribeOptions.Snapshot` starts the subscription with a `Reset` event that holds the
  current rows. It is taken atomically, so a subscriber that gets `Resync` can resubscribe
  without a gap or a duplicate.
- `Resync`, `Failed` and `Closed` are terminal: the channel closes after them.
- The channel holds one slot beyond `Buffer`, so the terminal event always fits. `Apply` never
  blocks on a subscriber.
- Event slices are shared between subscribers, and are read-only.

### 13. Lifecycle details

- `Register` refuses a live module (`ErrModuleExists`).
- Both `Register` and `Replace` accept a failed module, which is how it comes back.
- A failed step fails the module, not the batch. `Apply` returns nil, because the batch is
  committed and the other modules have it.
- Subscribers of the failed module get `Failed`. `Snapshot` of its outputs explains that the
  module failed.
- On start, a stored module that fails to rebuild is logged and left `failed`. It doesn't fail
  `New`; `Stats`/`Modules` show it.
- A replaced module keeps its place in the registration order, which is also the order
  modules step in.

### 14. Timeouts

- `StepTimeout` defaults to 5 s; a negative value disables it. Without a default, one infinite
  loop in a view would hang the engine forever.
- The spec's hydrate bound became `RegisterTimeout`, which covers loading, defining and
  hydrating.
  - Evaluation and definition run user code too.
  - In strict-mode modules, ekuma implements proper tail calls, so `const f = () => f()` loops
    forever instead of overflowing the stack.

### 15. The `ivm` module's exports

- `orderBy` and `groupedOrderBy` are db-ivm 1.0.0-rc.1.7's `orderByWithFractionalIndex` and
  `groupedOrderByWithFractionalIndex`. That version has no plain `orderBy`.
- They, `topK` and `groupedTopK` produce **indexed** outputs: rows carry a fractional index,
  and snapshots sort by it.
- Indexing is tracked on the stream the operator returns. Piping after it, for example with a
  `map`, gives a plain output.
- `groupByOperators` (`sum`, `count`, `avg`, `min`, `max`, `median`, `mode`) is exported too,
  since `groupBy` is unusable without it.

### 16. Snapshot order

- Indexed outputs sort by index, which is their order.
- Other outputs sort by key: numbers first, numerically, then strings. This makes snapshots
  deterministic and comparable across restarts.

### 17. Modules only step for sources they read

A batch that touches only `customers` doesn't run a module that reads only `orders`.

### 18. Imports

The loader resolves these specifiers:

- `"ivm"`, a synthetic module;
- relative files under the views root (anything leaving it is rejected);
- JSON files.

Rules:

- Extensionless imports try `.ts`, `.js` and `index.*`.
- `./x.js` also finds `./x.ts`, matching TypeScript's convention.
- Imports are only possible during registration. A dynamic `import()` at run time rejects.
- TypeScript is transpiled in-process by esbuild's Go API (`api.Transform`), which strips
  types only.
