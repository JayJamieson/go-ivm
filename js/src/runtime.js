// The go-ivm runtime: the operators that view modules import from "ivm", the source store, and
// the per-module graphs. The Go engine drives it through globalThis.__ivm with JSON strings, one
// call per batch and module, never one per row.
import * as D from './dbivm.js'
import { sumBy } from './sumBy.js'

// ---- console: the only host facility views get (no timers, no I/O) ----

const show = (v) => {
  if (typeof v === 'string') return v
  if (v instanceof Error) return v.stack || String(v)
  try {
    const s = JSON.stringify(v)
    return s === undefined ? String(v) : s
  } catch {
    return String(v)
  }
}
const logAt = (level) => (...args) => globalThis.__ivmHost.log(level, args.map(show).join(' '))
globalThis.console = { log: logAt('info'), info: logAt('info'), debug: logAt('debug'), warn: logAt('warn'), error: logAt('error') }

// ---- the "ivm" module that views import ----

// Outputs whose values are [row, fractionalIndex]; the engine materializes them with the index.
const indexedStreams = new WeakSet()
const indexed = (op) => (stream) => {
  const out = op(stream)
  indexedStreams.add(out)
  return out
}

// rekey(fn) maps [k, v] to [fn(v), v].
const rekey = (fn) => D.map(([, v]) => [fn(v), v])

const exportsForViews = {
  // db-ivm, unchanged
  map: D.map,
  filter: D.filter,
  concat: D.concat,
  consolidate: D.consolidate,
  distinct: D.distinct,
  reduce: D.reduce,
  groupBy: D.groupBy,
  groupByOperators: D.groupByOperators,
  tap: D.tap,
  join: (other, type = 'inner') => D.join(other, type),
  // ordered windows, materialized with their fractional index
  topK: (compare, options) => indexed(D.topKWithFractionalIndex(compare, options)),
  groupedTopK: (compare, options) => indexed(D.groupedTopKWithFractionalIndex(compare, options)),
  orderBy: (valueFn, options) => indexed(D.orderByWithFractionalIndex(valueFn, options)),
  groupedOrderBy: (valueFn, options) => indexed(D.groupedOrderByWithFractionalIndex(valueFn, options)),
  // go-ivm additions
  sumBy,
  rekey,
}

// ---- sources: the current row per key ----

// sources[i] = { name, key, rows: Map<keyString, [key, row]>, diffs: [[[key, row], mult], ...] }.
// The stored tuple is the stream element itself, so a retraction reuses the inserted object.
let sources = []
const sourceIndex = new Map()

function init(sourcesJSON) {
  sources = JSON.parse(sourcesJSON).map(({ name, key }) => ({ name, key, rows: new Map(), diffs: [] }))
  sources.forEach((s, i) => sourceIndex.set(s.name, i))
}

// load bulk-inserts rows on start, before any module exists: [[keyString, row], ...].
function load(si, rowsJSON) {
  const src = sources[si]
  const keyField = src.key
  for (const [k, row] of JSON.parse(rowsJSON)) src.rows.set(k, [row[keyField], row])
}

// apply turns a batch into diffs: an upsert retracts the old row and inserts the new one, a
// delete retracts. batchJSON is [[sourceIndex, keyString, row | null], ...].
function apply(batchJSON) {
  for (const [si, k, row] of JSON.parse(batchJSON)) {
    const src = sources[si]
    const old = src.rows.get(k)
    if (old !== undefined) src.diffs.push([old, -1])
    if (row === null) {
      src.rows.delete(k)
    } else {
      const t = [row[src.key], row]
      src.rows.set(k, t)
      src.diffs.push([t, 1])
    }
  }
}

function endBatch() {
  for (const s of sources) if (s.diffs.length) s.diffs = []
}

const sizes = () => JSON.stringify(sources.map((s) => s.rows.size))

// ---- modules: one db-ivm graph each ----

const modules = new Map()
const OUTPUT_NAME = /^[A-Za-z0-9_][A-Za-z0-9_.-]*$/

// define runs a view's default export once to build its graph, and validates the result.
function define(id, fn) {
  if (typeof fn !== 'function') throw new TypeError('the module must export a default function')
  const graph = new D.D2()
  const inputs = new Map() // sourceIndex -> RootStreamBuilder
  const source = (name) => {
    const si = sourceIndex.get(name)
    if (si === undefined) {
      throw new Error(`unknown source ${JSON.stringify(name)}; known sources: ${sources.map((s) => s.name).join(', ')}`)
    }
    let input = inputs.get(si)
    if (!input) inputs.set(si, (input = graph.newInput()))
    return input
  }
  const result = fn({ source })
  if (result !== null && typeof result === 'object' && typeof result.then === 'function') {
    throw new TypeError('the default export must build the graph synchronously, not return a promise')
  }
  if (result === null || typeof result !== 'object' || Array.isArray(result)) {
    throw new TypeError('the default export must return an object of named output streams')
  }
  const names = Object.keys(result)
  if (names.length === 0) throw new TypeError('the default export returned no outputs')
  const mod = { graph, inputs, outputs: [], pending: [] }
  names.forEach((name, oi) => {
    if (!OUTPUT_NAME.test(name)) throw new TypeError(`output name ${JSON.stringify(name)} must match ${OUTPUT_NAME}`)
    const stream = result[name]
    if (!(stream instanceof D.StreamBuilder)) throw new TypeError(`output ${name} is not a stream`)
    if (stream.graph !== graph) throw new TypeError(`output ${name} is a stream of another module`)
    const isIndexed = indexedStreams.has(stream)
    mod.outputs.push({ name, indexed: isIndexed })
    stream.pipe(D.output((message) => collect(mod, name, oi, isIndexed, message)))
  })
  if (inputs.size === 0) throw new TypeError('the module reads no sources')
  graph.finalize()
  modules.set(id, mod)
  return JSON.stringify({ sources: [...inputs.keys()].map((si) => sources[si].name), outputs: mod.outputs })
}

// collect queues an output message as [outputIndex, key, multiplicity, index | null, row].
function collect(mod, name, oi, isIndexed, message) {
  const pending = mod.pending
  for (const [kv, mult] of message.getInner()) {
    if (!Array.isArray(kv) || kv.length !== 2) {
      throw new TypeError(`output ${name} must carry [key, row] pairs, got ${preview(kv)}`)
    }
    const key = kv[0]
    if (typeof key !== 'string' && typeof key !== 'number') {
      throw new TypeError(`output ${name}: keys must be strings or numbers, got ${preview(key)}`)
    }
    if (isIndexed) pending.push([oi, key, mult, kv[1][1], kv[1][0]])
    else pending.push([oi, key, mult, null, kv[1]])
  }
}

function preview(v) {
  try {
    const s = JSON.stringify(v)
    return s === undefined ? String(v) : s.length > 120 ? s.slice(0, 117) + '...' : s
  } catch {
    return String(v)
  }
}

// flush returns the module's queued output changes as JSON, or "" when there are none.
function flush(mod) {
  if (mod.pending.length === 0) return ''
  const p = mod.pending
  mod.pending = []
  return JSON.stringify(p)
}

function hydrate(id) {
  const mod = modules.get(id)
  for (const [si, input] of mod.inputs) {
    const rows = sources[si].rows
    if (rows.size === 0) continue
    const data = new Array(rows.size)
    let i = 0
    for (const t of rows.values()) data[i++] = [t, 1]
    input.sendData(new D.MultiSet(data))
  }
  mod.graph.run()
  return flush(mod)
}

// step runs a module's graph over the current batch's diffs.
function step(id) {
  const mod = modules.get(id)
  let any = false
  for (const [si, input] of mod.inputs) {
    const diffs = sources[si].diffs
    if (diffs.length === 0) continue
    input.sendData(new D.MultiSet(diffs))
    any = true
  }
  if (!any) return ''
  mod.graph.run()
  return flush(mod)
}

function drop(id) {
  modules.delete(id)
}

globalThis.__ivm = {
  exports: exportsForViews,
  exportNames: () => JSON.stringify(Object.keys(exportsForViews)),
  init,
  load,
  apply,
  endBatch,
  sizes,
  define,
  hydrate,
  step,
  drop,
}
