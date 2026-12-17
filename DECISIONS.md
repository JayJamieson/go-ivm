# Design decisions

Notes on choices made while building go-ivm. Several of them change the original design,
and the reason is given for each.

## Hydrating a new module blocks batches

`Register` and `Replace` load the new module on the engine goroutine, so any `Apply` calls
wait until they finish.

The alternatives were worse. Hydrating on a separate engine and handing the result over
doesn't work, because ekuma values belong to their VM and a graph can't move between VMs.
Hydrating in slices between batches is possible, but you have to track which keys have
already been sent so that later diffs only go to those. That adds a half-hydrated state and
a lot of bookkeeping. With `sumBy` views, hydrating 110k rows takes about half a second, so
I left it out for now.

Reads aren't affected, because outputs live in Go (see below). `RegisterTimeout` and the
`Register` context limit how long a hydrate can take. If long hydrates become a problem,
slicing is the next step.

## Modules don't share graphs

db-ivm won't add operators to a graph after `finalize()`, so each module has its own graph.
What modules do share is the source data. Each row is stored once in the VM, and every graph
gets the same object. If several views need the same intermediate result, put them in one
module with several outputs.

## Outputs live in Go

Originally the VM was going to keep the materialized outputs. Instead, JavaScript just
collects each batch's output diffs and Go keeps the current rows. This means `Snapshot` and
`Subscribe` never have to wait for the VM, and Go maps are a lot cheaper than JS objects on
an interpreter. The only things that cross the boundary are one JSON string per batch going
in and one per module coming out.

Go groups the diffs by key and checks that each key ends up with a single row. It compares
rows by their JSON. A retraction can serialize the same row with its properties in a
different order, so before reporting a violation it compares again on a normalised form.

## Go handles persistence

`Apply` checks each row and pulls out its key in Go, then writes the batch and its offset to
SQLite in one transaction before the VM sees it. If the write fails, nothing has changed.
Once it succeeds, the batch always reaches the VM. If updating the VM's rows ever fails
after that, the engine marks itself broken, and reopening it rebuilds everything from the
store.

The earlier prototypes exposed SQLite to JavaScript. That isn't needed here, because Go
already has the row JSON. On startup Go sends the stored rows to the VM in chunks of 20k.

## Views only get console

The VM has no timers, file system or network, which keeps views pure. `Date.now()` is
frozen at 0 and `Math.random()` is seeded. That doesn't make using them correct, but at
least a rebuild gives the same result.

db-ivm only touches `File` behind a `typeof` check, so the bundle doesn't need any Node
shims. It's parsed once per process and shared between engines.

## `sumBy` keeps exact totals

A running `+=` total drifts. In testing, 69051.64 became 69051.64000000007, and a view
rebuilt after a restart didn't match the one it replaced. `sumBy` keeps each total as an
exact sum of floats (Shewchuk's algorithm, the one behind Python's `math.fsum`) and rounds
it once on output. The result depends only on the current rows, not the order the changes
arrived in, so restarts give the exact same numbers. It costs a couple of extra float
operations per field and didn't make a measurable difference in the benchmarks.

## The module registry stores every file

When a module is registered, the engine saves its entry file and every file it imported, not
just its ID and code. A restart rebuilds exactly what was registered, even if the views
directory has changed since. Use `Replace` to deploy new code.

## Keys

`Source.Key` is a top-level field whose value must be a string or a number. Rows are matched
by the key's string form, the way JavaScript's `String()` would print it, so
`Delete("orders", "42")` removes the row with numeric id 42. Streams still carry the original
value, so numeric keys can be joined to numeric foreign keys.

## Subscriptions

`Subscribe` returns an error if the output doesn't exist. With `Snapshot: true` the first
event is a `Reset` holding the current rows, taken under the same lock as the subscription,
so nothing is missed. A subscriber that gets `Resync` can use that to start again.

`Resync`, `Failed` and `Closed` are always the last event before the channel closes. The
channel has one extra slot beyond `Buffer`, so the last event always fits and `Apply` never
blocks.

## Failures and timeouts

- A module that fails a step is marked failed, but the batch itself still succeeds, because
  it's already committed and the other modules have processed it.
- A failed module can be brought back with `Register` or `Replace`.
- If a saved module can't be rebuilt on startup, it's logged and left failed rather than
  making `New` fail.

`StepTimeout` defaults to 5s. Without a default, one infinite loop would hang the engine for
good. `RegisterTimeout` covers loading, defining and hydrating, since all of those run user
code. ekuma does proper tail calls in modules, so a recursive function can loop forever
instead of overflowing the stack.

## Smaller choices

- `orderBy` and `groupedOrderBy` are db-ivm's `orderByWithFractionalIndex` and
  `groupedOrderByWithFractionalIndex`, because this version of db-ivm has no plain `orderBy`.
- `groupByOperators` is exported, since `groupBy` isn't usable without it.
- Snapshots of unordered outputs are sorted by key, numbers first. That makes them easy to
  compare.
- A batch only steps the modules that read one of its sources.
- Extensionless imports try `.ts`, then `.js`, then `index.*`. An import of `./x.js` also
  finds `./x.ts`.
- `import()` only works while a module is being registered.
- go-ivm stays on ekuma v0.5.2. v0.6.0 is still an alpha and doesn't add anything go-ivm needs.
- Outputs don't declare schemas. Go gets the rows as JSON and decodes them however it likes.
