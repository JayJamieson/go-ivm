// The scenario's three views as a first draft would write them: join every order to its
// customer, then groupBy. groupBy keeps every input row and rescans a whole group per change,
// and the join hashes each order row (more than two orders share a customer key).
// build(true) (groupby_keyed.js) joins [customerId, [orderId, order]] tuples instead, which
// db-ivm indexes without hashing the row.
import { filter, groupBy, groupByOperators, join, map, rekey, topK } from "ivm"

const { sum, count } = groupByOperators
export const build = (KEYED) => function scenario({ source }) {
  const orders = source("orders")
  const customers = source("customers")
  const live = orders.pipe(filter(([, o]) => o.status !== "cancelled"))
  const byCustomer = KEYED
    ? live.pipe(map(([id, o]) => [o.customerId, [id, o]]))
    : live.pipe(rekey((o) => o.customerId))
  return {
    top10: live.pipe(
      groupBy(([, o]) => ({ customerId: o.customerId }), { revenue: sum(([, o]) => o.amount) }),
      map(([, v]) => [v.customerId, { customerId: v.customerId, revenue: v.revenue }]),
      topK((a, b) => b.revenue - a.revenue || a.customerId - b.customerId, { limit: 10 }),
    ),
    byRegion: byCustomer.pipe(
      join(customers),
      map(([, [o, c]]) => ({ region: c.region, amount: (KEYED ? o[1] : o).amount })),
      groupBy((r) => ({ region: r.region }), { revenue: sum((r) => r.amount), orders: count() }),
      map(([, v]) => [v.region, { revenue: v.revenue, orders: v.orders }]),
    ),
    byStatus: orders.pipe(
      groupBy(([, o]) => ({ status: o.status }), { orders: count() }),
      map(([, v]) => [v.status, { orders: v.orders }]),
    ),
  }
}

export default build(false)
