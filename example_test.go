package ivm_test

import (
	"context"
	"fmt"
	"log"

	ivm "github.com/JayJamieson/go-ivm"
)

const revenueView = `
import { filter, join, sumBy, topK } from "ivm"

export default function revenue({ source }) {
  const perCustomer = source("orders").pipe(
    filter(([, o]) => o.status !== "cancelled"),
    sumBy(([, o]) => o.customerId, { revenue: ([, o]) => o.amount, orders: () => 1 }),
  )
  return {
    top: perCustomer.pipe(topK((a, b) => b.revenue - a.revenue, { limit: 2 })),
    by_region: perCustomer.pipe(
      join(source("customers")),
      sumBy(([, [, c]]) => c.region, { revenue: ([, [t]]) => t.revenue }),
    ),
  }
}`

func Example() {
	ctx := context.Background()
	eng, err := ivm.New(ctx, ivm.Options{
		Sources: []ivm.Source{{Name: "orders", Key: "id"}, {Name: "customers", Key: "id"}},
		// Store: ivm.SQLiteStore("state.db"), to persist sources and modules.
	})
	if err != nil {
		log.Fatal(err)
	}
	defer eng.Close()

	if _, err := eng.Register(ctx, ivm.Module{ID: "sales", Code: revenueView}); err != nil {
		log.Fatal(err)
	}
	sub, err := eng.Subscribe("sales/by_region", ivm.SubscribeOptions{})
	if err != nil {
		log.Fatal(err)
	}
	defer sub.Close()

	err = eng.Apply(ctx, ivm.Batch{Offset: "lsn-1", Changes: []ivm.Change{
		ivm.Upsert("customers", `{"id": 1, "region": "NZ"}`),
		ivm.Upsert("customers", `{"id": 2, "region": "AU"}`),
		ivm.Upsert("orders", `{"id": 10, "customerId": 1, "status": "paid", "amount": 30}`),
		ivm.Upsert("orders", `{"id": 11, "customerId": 2, "status": "paid", "amount": 20}`),
		ivm.Upsert("orders", `{"id": 12, "customerId": 2, "status": "paid", "amount": 25}`),
	}})
	if err != nil {
		log.Fatal(err)
	}
	err = eng.Apply(ctx, ivm.Batch{Offset: "lsn-2", Changes: []ivm.Change{
		ivm.Delete("orders", "12"),
	}})
	if err != nil {
		log.Fatal(err)
	}

	snap, err := eng.Snapshot(ctx, "sales/top")
	if err != nil {
		log.Fatal(err)
	}
	for _, r := range snap.Rows {
		fmt.Printf("top: customer %s %s\n", r.Key, r.Row)
	}
	for range 2 {
		ev := <-sub.Events()
		for _, c := range ev.Changes {
			fmt.Printf("%s %s: %s %s %s\n", ev.Offset, ev.Output, c.Op, c.Key, c.Row)
		}
	}
	// Output:
	// top: customer 1 {"revenue":30,"orders":1}
	// top: customer 2 {"revenue":20,"orders":1}
	// lsn-1 sales/by_region: upsert "NZ" {"revenue":30}
	// lsn-1 sales/by_region: upsert "AU" {"revenue":45}
	// lsn-2 sales/by_region: upsert "AU" {"revenue":20}
}
