package ring_test

import (
	"fmt"
	"path"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/twharmon/ring"
)

type benchRecord struct {
	A int64
	B uint32
	C float32
}

func openWarmBenchDB(b *testing.B, capacity int64) *ring.DB[benchRecord] {
	b.Helper()
	dir := b.TempDir()
	db, err := ring.Open[benchRecord](path.Join(dir, "bench.db"), ring.Records(capacity))
	if err != nil {
		b.Fatalf("open: %s", err)
	}
	b.Cleanup(func() {
		if err := db.Close(); err != nil {
			b.Errorf("close: %s", err)
		}
	})
	rec := benchRecord{A: 1, B: 2, C: 3}
	for range capacity {
		if err := db.Append(rec); err != nil {
			b.Fatalf("append: %s", err)
		}
	}
	return db
}

func BenchmarkAppend(b *testing.B) {
	db, err := ring.Open[benchRecord](path.Join(b.TempDir(), "bench.db"), ring.Records(1<<20))
	if err != nil {
		b.Fatalf("open: %s", err)
	}
	defer db.Close()
	for b.Loop() {
		if err := db.Append(benchRecord{
			A: 1,
			B: 2,
			C: 3,
		}); err != nil {
			b.Fatalf("append: %s", err)
		}
	}
}

func BenchmarkAppendParallel(b *testing.B) {
	db := openWarmBenchDB(b, 1<<20)
	rec := benchRecord{A: 1, B: 2, C: 3}
	var errOnce sync.Once
	var appendErr error

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := db.Append(rec); err != nil {
				errOnce.Do(func() { appendErr = err })
				return
			}
		}
	})
	b.StopTimer()

	if appendErr != nil {
		b.Fatalf("append: %s", appendErr)
	}
	if secs := b.Elapsed().Seconds(); secs > 0 {
		b.ReportMetric(float64(b.N)/secs, "appends/s")
	}
}

func BenchmarkAppendConcurrent(b *testing.B) {
	db := openWarmBenchDB(b, 1<<20)
	rec := benchRecord{A: 1, B: 2, C: 3}
	const batchSize int64 = 256

	for _, writers := range []int{1, 2, 4, 8, 16, 64} {
		b.Run(fmt.Sprintf("writers=%d", writers), func(b *testing.B) {
			var remaining atomic.Int64
			remaining.Store(int64(b.N))
			var ready, done sync.WaitGroup
			ready.Add(writers)
			done.Add(writers)
			start := make(chan struct{})
			var errOnce sync.Once
			var appendErr error

			for range writers {
				go func() {
					defer done.Done()
					ready.Done()
					<-start
					for {
						end := remaining.Add(-batchSize)
						lo := end + batchSize
						if lo <= 0 {
							return
						}
						n := min(batchSize, lo)
						for range n {
							if err := db.Append(rec); err != nil {
								errOnce.Do(func() { appendErr = err })
								return
							}
						}
					}
				}()
			}

			ready.Wait()
			b.ResetTimer()
			close(start)
			done.Wait()
			b.StopTimer()

			if appendErr != nil {
				b.Fatalf("append: %s", appendErr)
			}
			if secs := b.Elapsed().Seconds(); secs > 0 {
				b.ReportMetric(float64(b.N)/secs, "appends/s")
			}
		})
	}
}

func BenchmarkScan100(b *testing.B) {
	db, err := ring.Open[benchRecord](path.Join(b.TempDir(), "bench.db"), ring.Records(1<<10))
	if err != nil {
		b.Fatalf("open: %s", err)
	}
	defer db.Close()
	for range 1 << 10 {
		if err := db.Append(benchRecord{
			A: 1,
			B: 2,
			C: 3,
		}); err != nil {
			b.Fatalf("append: %s", err)
		}
	}
	var sink int64
	for b.Loop() {
		for rec, err := range db.Scan(ring.Limit(100)) {
			if err != nil {
				b.Fatalf("scan: %s", err)
			}
			sink += rec.A
		}
	}
	_ = sink
}
