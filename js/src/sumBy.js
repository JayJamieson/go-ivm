// sumBy: running totals per group. It keeps one accumulator per group, never the input rows, so
// memory is O(groups) and a change costs O(fields): += multiplicity * value. db-ivm's groupBy
// stores every input row and rescans the whole group on each change.
//
// Only invertible aggregates fit (sums and counts; derive averages from them).
//
// Totals are exact: each is kept as a sum of non-overlapping floats (Shewchuk's algorithm, as in
// Python's math.fsum) and emitted correctly rounded. So a total never drifts, however many
// updates it absorbs, and it depends only on the current rows, not on the order of changes: a
// view rebuilt after a restart holds the same numbers, bit for bit. A plain running += would
// drift (69051.64 becomes 69051.64000000007) and differ from its own rebuild.
import { DifferenceStreamWriter, MultiSet, StreamBuilder, UnaryOperator } from './dbivm.js'

class SumByOperator extends UnaryOperator {
  #groups = new Map()
  #keyFn
  #names
  #fns

  constructor(input, output, keyFn, fields) {
    super(input, output)
    this.#keyFn = keyFn
    this.#names = Object.keys(fields)
    this.#fns = this.#names.map((n) => fields[n])
    for (let i = 0; i < this.#fns.length; i++) {
      if (typeof this.#fns[i] !== 'function') throw new TypeError(`sumBy: field ${this.#names[i]} must be a function`)
    }
  }

  run() {
    const touched = new Set()
    const fns = this.#fns
    const nf = fns.length
    for (const message of this.inputMessages()) {
      for (const [row, mult] of message.getInner()) {
        const key = this.#keyFn(row)
        // Primitive keys group as themselves; objects and arrays by their JSON text.
        const gk = key !== null && typeof key === 'object' ? JSON.stringify(key) : key
        let g = this.#groups.get(gk)
        if (g === undefined) {
          g = { key: gk, n: 0, sums: Array.from({ length: nf }, () => []), out: null }
          this.#groups.set(gk, g)
        }
        g.n += mult
        const sums = g.sums
        for (let i = 0; i < nf; i++) {
          const x = mult * fns[i](row)
          if (!Number.isFinite(x)) throw new TypeError(`sumBy: field ${this.#names[i]} gave ${fns[i](row)}, not a finite number`)
          addExact(sums[i], x)
        }
        touched.add(g)
      }
    }
    if (touched.size === 0) return
    const out = []
    const names = this.#names
    for (const g of touched) {
      if (g.out !== null) out.push([g.out, -1])
      if (g.n > 0) {
        const v = {}
        for (let i = 0; i < nf; i++) v[names[i]] = roundExact(g.sums[i])
        g.out = [g.key, v]
        out.push([g.out, 1])
      } else {
        g.out = null
        this.#groups.delete(g.key)
      }
    }
    this.output.sendData(new MultiSet(out))
  }
}

// addExact adds x to the exact sum held in partials: non-overlapping floats in increasing
// magnitude (Shewchuk). Sums of integers and of short decimals keep one or two partials.
function addExact(p, x) {
  let i = 0
  for (let j = 0; j < p.length; j++) {
    let y = p[j]
    if (Math.abs(x) < Math.abs(y)) {
      const t = x
      x = y
      y = t
    }
    const hi = x + y
    const lo = y - (hi - x)
    if (lo !== 0) p[i++] = lo
    x = hi
  }
  p.length = i
  p.push(x)
}

// roundExact returns the exact sum in partials, correctly rounded (half to even): a function of
// the sum alone, whatever partials represent it.
function roundExact(p) {
  let n = p.length
  if (n === 0) return 0
  let hi = p[--n]
  let lo = 0
  while (n > 0) {
    const x = hi
    const y = p[--n]
    hi = x + y
    lo = y - (hi - x)
    if (lo !== 0) break
  }
  if (n > 0 && ((lo < 0 && p[n - 1] < 0) || (lo > 0 && p[n - 1] > 0))) {
    const y = lo * 2
    const x = hi + y
    if (y === x - hi) hi = x
  }
  return hi === 0 ? 0 : hi // no -0
}

// sumBy(keyFn, fields) maps a stream of rows to [groupKey, { field: total, ... }].
// db-ivm's unaryOperator helper is internal, so this wires the operator the same way.
export function sumBy(keyFn, fields) {
  if (typeof keyFn !== 'function') throw new TypeError('sumBy: keyFn must be a function')
  if (fields === null || typeof fields !== 'object') throw new TypeError('sumBy: fields must be an object of functions')
  return (stream) => {
    const output = new StreamBuilder(stream.graph, new DifferenceStreamWriter())
    stream.graph.addOperator(new SumByOperator(stream.connectReader(), output.writer, keyFn, fields))
    return output
  }
}
