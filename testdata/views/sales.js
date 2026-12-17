import { filter, join, sumBy, topK } from "ivm"

export const id = "sales"

export default function sales({ source }) {
  const orders = source("orders") // [orderId, order]
  const customers = source("customers") // [customerId, customer]
  const perCustomer = orders.pipe(
    filter(([, o]) => o.status !== "cancelled"),
    sumBy(([, o]) => o.customerId, { revenue: ([, o]) => o.amount, orders: () => 1 }),
  ) // [customerId, { revenue, orders }]
  return {
    top_customers: perCustomer.pipe(topK((a, b) => b.revenue - a.revenue, { limit: 10 })),
    revenue_by_region: perCustomer.pipe(
      join(customers), // [customerId, [totals, customer]]
      sumBy(([, [, c]]) => c.region, { revenue: ([, [t]]) => t.revenue, orders: ([, [t]]) => t.orders }),
    ),
  }
}
