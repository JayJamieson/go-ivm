package ivm

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"
)

// The scenario workload (ported from the gojs research harness): a service keeps three live
// views over customers and orders, updated from a change stream (CDC).
//
//	byRegion: revenue and order count per region (orders that are not cancelled)
//	top10:    the ten customers with the most revenue
//	byStatus: order count per status
//
// The change mix is 70% order updates, 25% new orders and 5% new customers. Views are checked
// against a from-scratch recomputation.

var (
	regions  = []string{"NZ", "AU", "US", "UK", "CA", "DE", "JP", "SG"}
	statuses = []string{"pending", "paid", "shipped", "delivered", "cancelled"}
)

type customer struct {
	ID     int
	Region string
}

type order struct {
	ID, CustomerID int
	Status         string
	Amount         float64
}

type scenario struct {
	seed      uint32
	customers []customer
	orders    []order
	nextOff   int
}

// rand is the harness's PRNG (mulberry32), so data matches the research runs.
func (s *scenario) rand() float64 {
	s.seed += 0x6d2b79f5
	t := (s.seed ^ (s.seed >> 15)) * (1 | s.seed)
	t = (t + (t^(t>>7))*(61|t)) ^ t
	return float64(t^(t>>14)) / 4294967296
}

func (s *scenario) pick(xs []string) string { return xs[int(s.rand()*float64(len(xs)))] }
func (s *scenario) amount() float64         { return math.Floor(s.rand()*50_000+0.5) / 100 }

func newScenario(customers, orders int) *scenario {
	s := &scenario{seed: 42}
	for i := range customers {
		s.customers = append(s.customers, customer{ID: i, Region: s.pick(regions)})
	}
	for i := range orders {
		s.orders = append(s.orders, order{ID: i, CustomerID: int(s.rand() * float64(customers)), Status: s.pick(statuses), Amount: s.amount()})
	}
	return s
}

func customerJSON(c customer) []byte {
	b := append([]byte(`{"id":`), strconv.Itoa(c.ID)...)
	b = append(b, `,"region":"`...)
	b = append(b, c.Region...)
	b = append(b, `","name":"Customer `...)
	b = strconv.AppendInt(b, int64(c.ID), 10)
	return append(b, `"}`...)
}

func orderJSON(o order) []byte {
	b := append([]byte(`{"id":`), strconv.Itoa(o.ID)...)
	b = append(b, `,"customerId":`...)
	b = strconv.AppendInt(b, int64(o.CustomerID), 10)
	b = append(b, `,"status":"`...)
	b = append(b, o.Status...)
	b = append(b, `","amount":`...)
	b = strconv.AppendFloat(b, o.Amount, 'f', -1, 64)
	return append(b, '}')
}

// initial returns every row as upserts.
func (s *scenario) initial() []Change {
	cs := make([]Change, 0, len(s.customers)+len(s.orders))
	for _, c := range s.customers {
		cs = append(cs, Upsert("customers", customerJSON(c)))
	}
	for _, o := range s.orders {
		cs = append(cs, Upsert("orders", orderJSON(o)))
	}
	return cs
}

// next returns one CDC event.
func (s *scenario) next() Change {
	r := s.rand()
	switch {
	case r < 0.7:
		i := int(s.rand() * float64(len(s.orders)))
		o := s.orders[i]
		o.Status = s.pick(statuses)
		if s.rand() < 0.3 {
			o.Amount = s.amount()
		}
		s.orders[i] = o
		return Upsert("orders", orderJSON(o))
	case r < 0.95:
		o := order{ID: len(s.orders), CustomerID: int(s.rand() * float64(len(s.customers))), Status: "pending", Amount: s.amount()}
		s.orders = append(s.orders, o)
		return Upsert("orders", orderJSON(o))
	}
	c := customer{ID: len(s.customers), Region: s.pick(regions)}
	s.customers = append(s.customers, c)
	return Upsert("customers", customerJSON(c))
}

func (s *scenario) batch(n int) Batch {
	b := Batch{Changes: make([]Change, n)}
	for i := range b.Changes {
		b.Changes[i] = s.next()
	}
	s.nextOff++
	b.Offset = strconv.Itoa(s.nextOff)
	return b
}

type regionTotals struct {
	Revenue float64 `json:"revenue"`
	Orders  int     `json:"orders"`
}

// check compares the engine's outputs of module id with a recomputation from scratch.
func (s *scenario) check(t testing.TB, eng *Engine, id string) {
	t.Helper()
	ctx := context.Background()
	region := map[int]string{}
	for _, c := range s.customers {
		region[c.ID] = c.Region
	}
	wantRegion := map[string]regionTotals{}
	wantStatus := map[string]int{}
	perCustomer := map[int]float64{}
	for _, o := range s.orders {
		wantStatus[o.Status]++
		if o.Status == "cancelled" {
			continue
		}
		r := wantRegion[region[o.CustomerID]]
		r.Revenue += o.Amount
		r.Orders++
		wantRegion[region[o.CustomerID]] = r
		perCustomer[o.CustomerID] += o.Amount
	}
	type cr struct {
		ID      int     `json:"customerId"`
		Revenue float64 `json:"revenue"`
	}
	var top []cr
	for id, rev := range perCustomer {
		top = append(top, cr{id, rev})
	}
	slices.SortFunc(top, func(a, b cr) int {
		if d := b.Revenue - a.Revenue; d != 0 {
			if d < 0 {
				return -1
			}
			return 1
		}
		return a.ID - b.ID
	})
	top = top[:min(10, len(top))]

	near := func(a, b float64) bool { return math.Abs(a-b) < 1e-6*math.Max(1, math.Abs(a)) }

	snap := func(name string) *Snapshot {
		sn, err := eng.Snapshot(ctx, id+"/"+name)
		if err != nil {
			t.Fatal(err)
		}
		return sn
	}
	gotRegion := map[string]regionTotals{}
	for _, r := range snap("byRegion").Rows {
		var k string
		var v regionTotals
		must(t, json.Unmarshal(r.Key, &k))
		must(t, json.Unmarshal(r.Row, &v))
		gotRegion[k] = v
	}
	if len(gotRegion) != len(wantRegion) {
		t.Errorf("%s byRegion: %d regions, want %d", id, len(gotRegion), len(wantRegion))
	}
	for k, w := range wantRegion {
		g := gotRegion[k]
		if !near(w.Revenue, g.Revenue) || w.Orders != g.Orders {
			t.Errorf("%s byRegion[%s] = %+v, want %+v", id, k, g, w)
		}
	}
	gotStatus := map[string]int{}
	for _, r := range snap("byStatus").Rows {
		var k string
		var v struct{ Orders int }
		must(t, json.Unmarshal(r.Key, &k))
		must(t, json.Unmarshal(r.Row, &v))
		gotStatus[k] = v.Orders
	}
	if fmt.Sprint(gotStatus) != fmt.Sprint(wantStatus) {
		t.Errorf("%s byStatus = %v, want %v", id, gotStatus, wantStatus)
	}
	tsnap := snap("top10")
	if !tsnap.Indexed {
		t.Errorf("%s top10 is not an indexed output", id)
	}
	var gotTop []cr
	for _, r := range tsnap.Rows {
		var v cr
		must(t, json.Unmarshal(r.Row, &v))
		gotTop = append(gotTop, v)
	}
	if len(gotTop) != len(top) {
		t.Fatalf("%s top10 has %d rows, want %d", id, len(gotTop), len(top))
	}
	for i := range top {
		if gotTop[i].ID != top[i].ID || !near(gotTop[i].Revenue, top[i].Revenue) {
			t.Errorf("%s top10[%d] = %+v, want %+v (got %v, want %v)", id, i, gotTop[i], top[i], gotTop, top)
			break
		}
	}
}

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

var scenarioSources = []Source{{Name: "orders", Key: "id"}, {Name: "customers", Key: "id"}}

// TestScenario runs the workload through each pipeline: hydrate, single changes, then
// batches, checking the views against a recomputation after each phase.
func TestScenario(t *testing.T) {
	ctx := context.Background()
	s := newScenario(1000, 10_000)
	eng, err := New(ctx, Options{Sources: scenarioSources, ViewsRoot: os.DirFS("testdata/views")})
	must(t, err)
	defer eng.Close()
	must(t, eng.Apply(ctx, Batch{Offset: "0", Changes: s.initial()}))
	pipelines := []string{"sumby", "groupby", "groupby_keyed"}
	for _, p := range pipelines {
		_, err := eng.Register(ctx, Module{ID: p, Path: "scenario/" + p + ".js"})
		must(t, err)
		s.check(t, eng, p)
	}
	for range 300 {
		must(t, eng.Apply(ctx, s.batch(1)))
	}
	for _, p := range pipelines {
		s.check(t, eng, p)
	}
	for range 10 {
		must(t, eng.Apply(ctx, s.batch(300)))
	}
	for _, p := range pipelines {
		s.check(t, eng, p)
	}
	// Every pipeline computes the same views.
	for _, out := range []string{"byRegion", "byStatus"} {
		a, _ := eng.Snapshot(ctx, "groupby/"+out)
		b, _ := eng.Snapshot(ctx, "groupby_keyed/"+out)
		if fmt.Sprint(a.Rows) != fmt.Sprint(b.Rows) {
			t.Errorf("%s differs between groupby and groupby_keyed", out)
		}
	}
	st := eng.Stats()
	if st.Sources["orders"] != len(s.orders) || st.Sources["customers"] != len(s.customers) {
		t.Errorf("Stats sources = %v, want %d orders, %d customers", st.Sources, len(s.orders), len(s.customers))
	}
	if st.Offset != strconv.Itoa(s.nextOff) {
		t.Errorf("offset %q, want %d", st.Offset, s.nextOff)
	}
	for _, p := range pipelines {
		ms := st.Modules[p]
		t.Logf("%-14s hydrate %v, %d steps, mean step %v", p, ms.HydrateTime.Round(1e5), ms.Steps, (ms.StepTotal / time.Duration(max(1, ms.Steps))).Round(1e3))
	}
}
