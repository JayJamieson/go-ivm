// db-ivm's public API, plus the graph internals that custom operators need. The package's
// "exports" map hides dist/esm/graph.js, so it is imported by path; it is the same file that
// index.js imports, so the bundle holds one copy of each class.
export * from '@tanstack/db-ivm'
export { UnaryOperator, DifferenceStreamWriter } from '../node_modules/@tanstack/db-ivm/dist/esm/graph.js'
