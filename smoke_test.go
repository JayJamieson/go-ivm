package ivm

import (
	"context"
	"os"
	"testing"
)

func TestSmoke(t *testing.T) {
	ctx := context.Background()
	eng, err := New(ctx, Options{
		Sources:   []Source{{Name: "orders", Key: "id"}, {Name: "customers", Key: "id"}},
		ViewsRoot: os.DirFS("testdata/views"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	err = eng.Apply(ctx, Batch{Offset: "1", Changes: []Change{
		Upsert("customers", `{"id":1,"region":"NZ"}`),
		Upsert("customers", `{"id":2,"region":"AU"}`),
		Upsert("orders", `{"id":10,"customerId":1,"status":"paid","amount":5}`),
		Upsert("orders", `{"id":11,"customerId":2,"status":"paid","amount":7}`),
	}})
	if err != nil {
		t.Fatal(err)
	}
	info, err := eng.Register(ctx, Module{Path: "sales.js"})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%+v", info)
	sub, err := eng.Subscribe("sales/top_customers", SubscribeOptions{Snapshot: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.Apply(ctx, Batch{Offset: "2", Changes: []Change{
		Upsert("orders", `{"id":12,"customerId":1,"status":"paid","amount":10}`),
		Delete("orders", "11"),
	}}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"sales/top_customers", "sales/revenue_by_region"} {
		s, err := eng.Snapshot(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range s.Rows {
			t.Logf("%s %s %s %s", name, r.Key, r.Row, r.Index)
		}
	}
	for i := 0; i < 2; i++ {
		ev := <-sub.Events()
		t.Logf("event %v %s %+v rows=%d", ev.Kind, ev.Offset, ev.Changes, len(ev.Rows))
	}
	t.Logf("%+v", eng.Stats())
}
