// Types for go-ivm view modules: the "ivm" module and the default export's shape.
// Reference this file from a tsconfig ("files" or "include") or with
// /// <reference path="ivm.d.ts" />. The engine strips types itself; this is for editors.

declare module "ivm" {
  /** A key of a keyed stream or output: compared by value. */
  export type Key = string | number

  /** A db-ivm stream builder. Operators are applied with pipe. */
  export interface Stream<T> {
    pipe<A>(o1: Op<T, A>): Stream<A>
    pipe<A, B>(o1: Op<T, A>, o2: Op<A, B>): Stream<B>
    pipe<A, B, C>(o1: Op<T, A>, o2: Op<A, B>, o3: Op<B, C>): Stream<C>
    pipe<A, B, C, D>(o1: Op<T, A>, o2: Op<A, B>, o3: Op<B, C>, o4: Op<C, D>): Stream<D>
    pipe<A, B, C, D, E>(o1: Op<T, A>, o2: Op<A, B>, o3: Op<B, C>, o4: Op<C, D>, o5: Op<D, E>): Stream<E>
    pipe<A, B, C, D, E, F>(o1: Op<T, A>, o2: Op<A, B>, o3: Op<B, C>, o4: Op<C, D>, o5: Op<D, E>, o6: Op<E, F>): Stream<F>
    pipe(...ops: Op<any, any>[]): Stream<any>
  }

  /** A piped operator. */
  export type Op<I, O> = (stream: Stream<I>) => Stream<O>

  /** What the default export receives. source(name) is a stream of [key, row]. */
  export interface ViewContext {
    source<Row = any>(name: string): Stream<[Key, Row]>
  }

  /** The default export: build the graph once and return named outputs of [key, row]. */
  export type View = (ctx: ViewContext) => Record<string, Stream<[Key, unknown]>>

  // ---- db-ivm, unchanged ----

  export function map<I, O>(fn: (value: I) => O): Op<I, O>
  export function filter<T>(fn: (value: T) => boolean): Op<T, T>
  export function concat<T>(other: Stream<T>): Op<T, T>
  export function consolidate<T>(): Op<T, T>
  export function distinct<T extends [unknown, unknown]>(by?: (value: T) => unknown): Op<T, T>
  export function tap<T>(fn: (data: unknown) => void): Op<T, T>
  /** Recomputes a key's values on every change: prefer sumBy for sums and counts. */
  export function reduce<K, V, R>(fn: (values: Array<[V, number]>) => Array<[R, number]>): Op<[K, V], [K, R]>

  export type JoinType = "inner" | "left" | "right" | "full" | "anti"
  /** Joins on the key. Outer joins give null for the missing side. Default: inner. */
  export function join<K, V1, V2>(other: Stream<[K, V2]>, type?: JoinType): Op<[K, V1], [K, [V1 | null, V2 | null]]>

  export interface AggregateFunction<T, R = any> {
    preMap: (data: T) => any
    reduce: (values: Array<[any, number]>) => any
    postMap?: (result: any) => R
  }
  /**
   * groupBy emits [JSON key, { ...keyFields, ...aggregates }]. It stores every input row and
   * rescans the whole group on each change; prefer sumBy for sums and counts.
   */
  export function groupBy<T, K extends Record<string, unknown>, A extends Record<string, AggregateFunction<T>>>(
    keyFn: (row: T) => K,
    aggregates?: A,
  ): Op<T, [string, K & { [P in keyof A]: any }]>
  export const groupByOperators: {
    sum<T>(fn?: (row: T) => number): AggregateFunction<T, number>
    count<T>(fn?: (row: T) => any): AggregateFunction<T, number>
    avg<T>(fn?: (row: T) => number): AggregateFunction<T, number>
    min<T>(fn?: (row: T) => number | string | Date | bigint): AggregateFunction<T>
    max<T>(fn?: (row: T) => number | string | Date | bigint): AggregateFunction<T>
    median<T>(fn?: (row: T) => number): AggregateFunction<T, number>
    mode<T>(fn?: (row: T) => number): AggregateFunction<T, number>
  }

  // ---- ordered windows: outputs carry a fractional index the engine materializes ----

  export interface WindowOptions {
    limit?: number | null
    offset?: number | null
  }
  /** The top rows by compare, over all keys. Keys must be unique per row. */
  export function topK<K extends Key, V>(compare: (a: V, b: V) => number, options?: WindowOptions): Op<[K, V], [K, [V, string]]>
  /** A top-K window per group. */
  export function groupedTopK<K extends Key, V>(
    compare: (a: V, b: V) => number,
    options: WindowOptions & { groupKeyFn: (key: K, value: V) => unknown },
  ): Op<[K, V], [K, [V, string]]>
  /** Orders rows by an extracted value (default comparison: < and >). */
  export function orderBy<K extends Key, V, S>(
    valueFn: (value: V) => S,
    options?: WindowOptions & { comparator?: (a: S, b: S) => number },
  ): Op<[K, V], [K, [V, string]]>
  export function groupedOrderBy<K extends Key, V, S>(
    valueFn: (value: V) => S,
    options: WindowOptions & { comparator?: (a: S, b: S) => number; groupKeyFn: (key: K, value: V) => unknown },
  ): Op<[K, V], [K, [V, string]]>

  // ---- go-ivm additions ----

  /**
   * Running totals per group: [groupKey, { field: total }]. O(groups) memory, O(fields) per
   * change; totals are exact (correctly rounded), so they never drift and do not depend on the
   * order of changes. Object keys group by their JSON text.
   */
  export function sumBy<T, F extends Record<string, (row: T) => number>>(
    keyFn: (row: T) => Key | object,
    fields: F,
  ): Op<T, [Key, { [P in keyof F]: number }]>
  /** Re-keys a stream: [k, v] becomes [fn(v), v]. */
  export function rekey<V, K>(fn: (value: V) => K): Op<[unknown, V], [K, V]>
}
