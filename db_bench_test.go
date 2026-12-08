package ring_test

import (
	"path"
	"testing"

	"github.com/twharmon/ring"
)

func BenchmarkAppend(b *testing.B) {
	type Record struct {
		A int64
		B uint32
		C float32
	}
	db, err := ring.Open[Record](path.Join(b.TempDir(), "bench.db"), ring.Records(1<<20))
	if err != nil {
		b.Fatalf("open: %s", err)
	}
	defer db.Close()
	for b.Loop() {
		if err := db.Append(Record{
			A: 1,
			B: 2,
			C: 3,
		}); err != nil {
			b.Fatalf("append: %s", err)
		}
	}
}

func BenchmarkScan100(b *testing.B) {
	type Record struct {
		A int64
		B uint32
		C float32
	}
	db, err := ring.Open[Record](path.Join(b.TempDir(), "bench.db"), ring.Records(1<<10))
	if err != nil {
		b.Fatalf("open: %s", err)
	}
	defer db.Close()
	for range 1 << 10 {
		if err := db.Append(Record{
			A: 1,
			B: 2,
			C: 3,
		}); err != nil {
			b.Fatalf("append: %s", err)
		}
	}
	var sink int64
	for b.Loop() {
		for rec, err := range db.Scan(ring.WithLimit(100)) {
			if err != nil {
				b.Fatalf("scan: %s", err)
			}
			sink += rec.A
		}
	}
	_ = sink
}
