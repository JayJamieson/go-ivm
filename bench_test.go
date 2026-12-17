package ivm

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"
)

// Scenario benchmarks, at the research harness's size by default (10k customers, 100k
// orders; IVM_BENCH_CUSTOMERS and IVM_BENCH_ORDERS override). Run them once each:
//
//	go test -run '^$' -bench Scenario -benchtime 1x
//
// Per pipeline (testdata/views/scenario/*.js) they report hydration time, single-change
// latency (one change per Apply, end to end: validation, JSON, the source store and the graph),
// throughput with 500-change batches, and the live heap after hydration.

func benchSize() (int, int) {
	c, o := 10_000, 100_000
	if v, err := strconv.Atoi(os.Getenv("IVM_BENCH_CUSTOMERS")); err == nil {
		c = v
	}
	if v, err := strconv.Atoi(os.Getenv("IVM_BENCH_ORDERS")); err == nil {
		o = v
	}
	return c, o
}

func liveHeapMB() float64 {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return float64(ms.HeapAlloc) / (1 << 20)
}

func pct(xs []time.Duration, p int) time.Duration {
	s := slices.Clone(xs)
	slices.Sort(s)
	return s[min(len(s)-1, len(s)*p/100)]
}

func BenchmarkScenario(b *testing.B) {
	for _, p := range []string{"sumby", "groupby_keyed", "groupby"} {
		b.Run(p, func(b *testing.B) {
			ctx := context.Background()
			customers, orders := benchSize()
			s := newScenario(customers, orders)
			eng, err := New(ctx, Options{Sources: scenarioSources, ViewsRoot: os.DirFS("testdata/views"), StepTimeout: -1})
			must(b, err)
			defer eng.Close()
			must(b, eng.Apply(ctx, Batch{Offset: "0", Changes: s.initial()}))
			base := liveHeapMB()
			const single, batches, batchSize = 500, 10, 500
			var hydrate, batched time.Duration
			var lat []time.Duration
			var heap float64
			for b.Loop() {
				t0 := time.Now()
				_, err := eng.Register(ctx, Module{ID: p, Path: "scenario/" + p + ".js"})
				must(b, err)
				hydrate += time.Since(t0)
				heap = liveHeapMB() - base
				for range single {
					bt := s.batch(1)
					t0 := time.Now()
					must(b, eng.Apply(ctx, bt))
					lat = append(lat, time.Since(t0))
				}
				for range batches {
					bt := s.batch(batchSize)
					t0 := time.Now()
					must(b, eng.Apply(ctx, bt))
					batched += time.Since(t0)
				}
				b.StopTimer()
				s.check(b, eng, p)
				must(b, eng.Unregister(ctx, p))
				b.StartTimer()
			}
			n := float64(b.N)
			b.ReportMetric(hydrate.Seconds()*1000/n, "hydrate-ms")
			b.ReportMetric(float64(pct(lat, 50).Microseconds())/1000, "p50-ms")
			b.ReportMetric(float64(pct(lat, 99).Microseconds())/1000, "p99-ms")
			b.ReportMetric(n*batches*batchSize/batched.Seconds(), "batched-changes/s")
			b.ReportMetric(heap, "views-heap-MB")
		})
	}
}

// BenchmarkRestart measures New on a populated SQLite store: read every row, rebuild the
// sumby views, ready to apply.
func BenchmarkRestart(b *testing.B) {
	ctx := context.Background()
	customers, orders := benchSize()
	s := newScenario(customers, orders)
	db := filepath.Join(b.TempDir(), "state.db")
	opts := Options{Sources: scenarioSources, ViewsRoot: os.DirFS("testdata/views"), Store: SQLiteStore(db)}
	eng, err := New(ctx, opts)
	must(b, err)
	t0 := time.Now()
	must(b, eng.Apply(ctx, Batch{Offset: "0", Changes: s.initial()}))
	initial := time.Since(t0)
	_, err = eng.Register(ctx, Module{ID: "sumby", Path: "scenario/sumby.js"})
	must(b, err)
	var persist time.Duration
	for range 10 {
		bt := s.batch(500)
		t0 := time.Now()
		must(b, eng.Apply(ctx, bt))
		persist += time.Since(t0)
	}
	must(b, eng.Close())
	for b.Loop() {
		eng, err := New(ctx, opts)
		must(b, err)
		b.StopTimer()
		if eng.Offset() != "10" {
			b.Fatalf("offset %q", eng.Offset())
		}
		s.check(b, eng, "sumby")
		must(b, eng.Close())
		b.StartTimer()
	}
	b.ReportMetric(float64(len(s.orders)+len(s.customers)), "rows")
	b.ReportMetric(initial.Seconds()*1000, "initial-load-ms")
	b.ReportMetric(persist.Seconds()*1000/10, "persist+apply-500-ms")
}
