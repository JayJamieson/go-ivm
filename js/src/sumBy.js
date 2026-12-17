// sumBy: running totals per group. It keeps one accumulator per group, never the input rows, so
// memory is O(groups) and a change costs O(fields): += multiplicity * value. db-ivm's groupBy
// stores every input row and rescans the whole group on each change.
//
// Only invertible aggregates fit (sums and counts; derive averages from them). Float totals can
// drift by rounding over many updates; sum integer cents when exactness matters.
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
          g = { key: gk, n: 0, sums: new Array(nf).fill(0), out: null }
          this.#groups.set(gk, g)
        }
        g.n += mult
        const sums = g.sums
        for (let i = 0; i < nf; i++) sums[i] += mult * fns[i](row)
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
        for (let i = 0; i < nf; i++) v[names[i]] = g.sums[i]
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
