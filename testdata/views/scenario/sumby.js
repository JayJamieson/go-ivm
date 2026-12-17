// The scenario's three views with running totals, aggregated before the join: one
// per-customer total (10k rows) feeds both the top 10 and the per-region totals, so the 100k
// orders are never joined. This is the recommended shape.
import { filter, join, map, sumBy, topK } from "ivm"

export default function scenario({ source }) {
  const orders = source("orders") // [orderId, order]
  const customers = source("customers") // [customerId, customer]
  const perCustomer = orders.pipe(
    filter(([, o]) => o.status !== "cancelled"),
    sumBy(([, o]) => o.customerId, { revenue: ([, o]) => o.amount, orders: () => 1 }),
  ) // [customerId, { revenue, orders }]
  return {
    top10: perCustomer.pipe(
      map(([customerId, t]) => [customerId, { customerId, revenue: t.revenue }]),
      topK((a, b) => b.revenue - a.revenue || a.customerId - b.customerId, { limit: 10 }),
    ),
    byRegion: perCustomer.pipe(
      join(customers), // [customerId, [totals, customer]]
      sumBy(([, [, c]]) => c.region, { revenue: ([, [t]]) => t.revenue, orders: ([, [t]]) => t.orders }),
    ),
    byStatus: orders.pipe(sumBy(([, o]) => o.status, { orders: () => 1 })),
  }
}
