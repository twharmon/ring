package ring_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/twharmon/ring"
)

type item struct {
	ID int64
}

func TestBasic(t *testing.T) {
	type Hit struct {
		Domain  ring.Str32
		Latency time.Duration
	}
	db, err := ring.Open[Hit](path.Join(t.TempDir(), "test.db"), ring.Records(1024))
	if err != nil {
		t.Fatalf("open: %s", err)
	}
	defer db.Close()

	if err := db.Append(Hit{
		Domain:  ring.MakeStr32("example.com"),
		Latency: time.Second,
	}); err != nil {
		t.Fatalf("append: %s", err)
	}

	var got []Hit
	for hit, err := range db.Scan() {
		if err != nil {
			t.Fatalf("scan: %s", err)
		}
		got = append(got, hit)
	}
	if len(got) != 1 {
		t.Fatalf("want 1 hit; got %d", len(got))
	}
	if got[0].Domain.String() != "example.com" {
		t.Fatalf("want %s; got %s", "example.com", got[0].Domain.String())
	}
	if got[0].Latency != time.Second {
		t.Fatalf("want %s; got %s", time.Second, got[0].Latency)
	}
}

func TestScanEmpty(t *testing.T) {
	db, err := ring.Open[item](path.Join(t.TempDir(), "empty.db"), ring.Records(16))
	if err != nil {
		t.Fatalf("open: %s", err)
	}
	defer db.Close()

	for rec, err := range db.Scan() {
		t.Fatalf("expected empty scan; got rec=%+v err=%v", rec, err)
	}
}

func TestScanWrapAndMultipleChunks(t *testing.T) {
	const capacity = 150
	const total = 220

	db, err := ring.Open[item](path.Join(t.TempDir(), "wrap.db"), ring.Records(capacity))
	if err != nil {
		t.Fatalf("open: %s", err)
	}
	defer db.Close()

	for i := int64(1); i <= total; i++ {
		if err := db.Append(item{ID: i}); err != nil {
			t.Fatalf("append %d: %s", i, err)
		}
	}

	var got []int64
	for rec, err := range db.Scan() {
		if err != nil {
			t.Fatalf("scan: %s", err)
		}
		got = append(got, rec.ID)
	}

	if len(got) != capacity {
		t.Fatalf("want %d records; got %d", capacity, len(got))
	}
	for i, id := range got {
		want := int64(total - i)
		if id != want {
			t.Fatalf("index %d: want %d; got %d", i, want, id)
		}
	}
}

func TestScanLimit(t *testing.T) {
	db, err := ring.Open[item](path.Join(t.TempDir(), "limit.db"), ring.Records(200))
	if err != nil {
		t.Fatalf("open: %s", err)
	}
	defer db.Close()

	for i := int64(1); i <= 100; i++ {
		if err := db.Append(item{ID: i}); err != nil {
			t.Fatalf("append: %s", err)
		}
	}

	cases := []struct {
		limit int
		want  int
	}{
		{-1, 0},
		{0, 0},
		{5, 5},
		{80, 80},
		{500, 100},
	}

	for _, tc := range cases {
		var got []int64
		for rec, err := range db.Scan(ring.Limit(tc.limit)) {
			if err != nil {
				t.Fatalf("limit=%d: scan: %s", tc.limit, err)
			}
			got = append(got, rec.ID)
		}
		if len(got) != tc.want {
			t.Fatalf("limit=%d: want %d records; got %d", tc.limit, tc.want, len(got))
		}
		for i, id := range got {
			want := int64(100 - i)
			if id != want {
				t.Fatalf("limit=%d idx=%d: want %d; got %d", tc.limit, i, want, id)
			}
		}
	}
}

func TestScanCursorPagination(t *testing.T) {
	t.Run("unwrapped reaches beginning cleanly", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "page.db"), ring.Records(16))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 7; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}

		var cur ring.Cursor
		var all []int64
		for range 4 {
			var page []int64
			for rec, err := range db.Scan(ring.Limit(3), ring.From(&cur)) {
				if err != nil {
					t.Fatalf("scan: %s", err)
				}
				page = append(page, rec.ID)
			}
			all = append(all, page...)
		}

		want := []int64{7, 6, 5, 4, 3, 2, 1}
		if len(all) != len(want) {
			t.Fatalf("want %v; got %v", want, all)
		}
		for i := range want {
			if all[i] != want[i] {
				t.Fatalf("want %v; got %v", want, all)
			}
		}
		if cur.Seq != 1 {
			t.Fatalf("want cursor seq 1; got %d", cur.Seq)
		}
	})

	t.Run("wrapped reports ErrLapped past retention", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "page_wrap.db"), ring.Records(4))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 10; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}

		var cur ring.Cursor
		var got []int64
		// Page 1: 10, 9
		for rec, err := range db.Scan(ring.Limit(2), ring.From(&cur)) {
			if err != nil {
				t.Fatalf("page 1: %s", err)
			}
			got = append(got, rec.ID)
		}
		// Page 2: 8, 7
		for rec, err := range db.Scan(ring.Limit(2), ring.From(&cur)) {
			if err != nil {
				t.Fatalf("page 2: %s", err)
			}
			got = append(got, rec.ID)
		}
		if cur.Seq != 7 {
			t.Fatalf("want cursor seq 7; got %d", cur.Seq)
		}
		// Page 3: seq 6 was evicted -> ErrLapped, cursor stays at 7
		var lapped bool
		for _, err := range db.Scan(ring.Limit(2), ring.From(&cur)) {
			if errors.Is(err, ring.ErrLapped) {
				lapped = true
			} else if err != nil {
				t.Fatalf("unexpected err: %s", err)
			}
		}
		if !lapped {
			t.Fatalf("expected ErrLapped")
		}
		if cur.Seq != 7 {
			t.Fatalf("expected cursor to remain 7 on ErrLapped; got %d", cur.Seq)
		}
	})

	t.Run("filtered pagination with new appends between pages", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "filter.db"), ring.Records(32))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 10; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}

		var cur ring.Cursor
		var evens []int64
		for rec, err := range db.Scan(ring.From(&cur)) {
			if err != nil {
				t.Fatalf("page 1: %s", err)
			}
			if rec.ID%2 == 0 {
				evens = append(evens, rec.ID)
				if len(evens) == 2 {
					break
				}
			}
		}
		// New appends should not duplicate or shift page 2
		for i := int64(11); i <= 15; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}
		for rec, err := range db.Scan(ring.From(&cur)) {
			if err != nil {
				t.Fatalf("page 2: %s", err)
			}
			if rec.ID%2 == 0 {
				evens = append(evens, rec.ID)
			}
		}

		want := []int64{10, 8, 6, 4, 2}
		if len(evens) != len(want) {
			t.Fatalf("want %v; got %v", want, evens)
		}
		for i := range want {
			if evens[i] != want[i] {
				t.Fatalf("want %v; got %v", want, evens)
			}
		}
	})
}

func TestScanLappedMidScan(t *testing.T) {
	const capacity = 100
	db, err := ring.Open[item](path.Join(t.TempDir(), "lapped.db"), ring.Records(capacity))
	if err != nil {
		t.Fatalf("open: %s", err)
	}
	defer db.Close()

	for i := int64(1); i <= capacity; i++ {
		if err := db.Append(item{ID: i}); err != nil {
			t.Fatalf("append: %s", err)
		}
	}

	var cur ring.Cursor
	var count int
	var lapped bool
	for rec, err := range db.Scan(ring.From(&cur)) {
		if err != nil {
			if errors.Is(err, ring.ErrLapped) {
				lapped = true
				break
			}
			t.Fatalf("unexpected err: %s", err)
		}
		count++
		if count == 1 {
			// Append inside the scan loop (also verifies no deadlock):
			// overwrites seq 1..50 so currentOldest becomes 51.
			for i := int64(capacity + 1); i <= capacity+50; i++ {
				if err := db.Append(item{ID: i}); err != nil {
					t.Fatalf("append inside scan: %s", err)
				}
			}
		}
		_ = rec
	}
	if !lapped {
		t.Fatalf("expected ErrLapped mid-scan")
	}
	// Chunk 1 (64 records: 100..37) was already copied before the appends, so the
	// reader yields 100..37, and then detects the lap on chunk 2 (nextSeq=36 < 51).
	if count != 64 {
		t.Fatalf("expected 64 yielded records before lap; got %d", count)
	}
	if cur.Seq != 37 {
		t.Fatalf("expected cursor seq 37; got %d", cur.Seq)
	}
}

func TestScanEarlyBreakAvoidsLap(t *testing.T) {
	const capacity = 100
	db, err := ring.Open[item](path.Join(t.TempDir(), "no_lap.db"), ring.Records(capacity))
	if err != nil {
		t.Fatalf("open: %s", err)
	}
	defer db.Close()

	for i := int64(1); i <= capacity; i++ {
		if err := db.Append(item{ID: i}); err != nil {
			t.Fatalf("append: %s", err)
		}
	}

	var got []int64
	for rec, err := range db.Scan() {
		if err != nil {
			t.Fatalf("unexpected err: %s", err)
		}
		got = append(got, rec.ID)
		if len(got) == 1 {
			// Overwrite oldest 10 records, far away from our early break
			for i := int64(101); i <= 110; i++ {
				if err := db.Append(item{ID: i}); err != nil {
					t.Fatalf("append: %s", err)
				}
			}
		}
		if len(got) == 5 {
			break
		}
	}
	want := []int64{100, 99, 98, 97, 96}
	if len(got) != len(want) {
		t.Fatalf("want %v; got %v", want, got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("want %v; got %v", want, got)
		}
	}
}

func TestClosed(t *testing.T) {
	db, err := ring.Open[item](path.Join(t.TempDir(), "closed.db"), ring.Records(200))
	if err != nil {
		t.Fatalf("open: %s", err)
	}
	for i := int64(1); i <= 100; i++ {
		if err := db.Append(item{ID: i}); err != nil {
			t.Fatalf("append: %s", err)
		}
	}

	// Close mid-scan (between chunk 1 and chunk 2)
	var sawClosed bool
	var n int
	for _, err := range db.Scan() {
		if err != nil {
			if errors.Is(err, ring.ErrClosed) {
				sawClosed = true
				break
			}
			t.Fatalf("unexpected err: %s", err)
		}
		n++
		if n == 1 {
			if err := db.Close(); err != nil {
				t.Fatalf("close: %s", err)
			}
		}
	}
	if !sawClosed {
		t.Fatalf("expected ErrClosed mid-scan")
	}

	// Append on closed db
	if err := db.Append(item{ID: 999}); !errors.Is(err, ring.ErrClosed) {
		t.Fatalf("want ErrClosed on Append; got %v", err)
	}

	// Scan on closed db
	sawClosed = false
	for _, err := range db.Scan() {
		if errors.Is(err, ring.ErrClosed) {
			sawClosed = true
		} else {
			t.Fatalf("want ErrClosed on Scan; got %v", err)
		}
	}
	if !sawClosed {
		t.Fatalf("expected ErrClosed on Scan")
	}
}

func TestRecoverAndScan(t *testing.T) {
	p := path.Join(t.TempDir(), "recover.db")
	const capacity = 16

	db, err := ring.Open[item](p, ring.Records(capacity))
	if err != nil {
		t.Fatalf("open 1: %s", err)
	}
	for i := int64(1); i <= 25; i++ {
		if err := db.Append(item{ID: i}); err != nil {
			t.Fatalf("append: %s", err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close: %s", err)
	}

	db, err = ring.Open[item](p, ring.Records(capacity))
	if err != nil {
		t.Fatalf("open 2: %s", err)
	}
	defer db.Close()

	var got []int64
	for rec, err := range db.Scan() {
		if err != nil {
			t.Fatalf("scan: %s", err)
		}
		got = append(got, rec.ID)
	}
	if len(got) != capacity {
		t.Fatalf("want %d; got %d", capacity, len(got))
	}
	for i, id := range got {
		want := int64(25 - i)
		if id != want {
			t.Fatalf("idx %d: want %d; got %d", i, want, id)
		}
	}
}

func TestRecoverBoundaries(t *testing.T) {
	cases := []struct {
		name     string
		capacity int64
		appends  int64
	}{
		{name: "cap1_empty", capacity: 1, appends: 0},
		{name: "cap1_full", capacity: 1, appends: 1},
		{name: "cap1_wrapped_once", capacity: 1, appends: 2},
		{name: "cap1_wrapped_multi", capacity: 1, appends: 5},
		{name: "cap8_empty", capacity: 8, appends: 0},
		{name: "cap8_single", capacity: 8, appends: 1},
		{name: "cap8_partial", capacity: 8, appends: 5},
		{name: "cap8_exact_full", capacity: 8, appends: 8},
		{name: "cap8_wrapped_by_1", capacity: 8, appends: 9},
		{name: "cap8_wrapped_mid", capacity: 8, appends: 13},
		{name: "cap8_exact_double", capacity: 8, appends: 16},
		{name: "cap8_double_wrapped", capacity: 8, appends: 17},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := path.Join(t.TempDir(), tc.name+".db")
			db, err := ring.Open[item](p, ring.Records(tc.capacity))
			if err != nil {
				t.Fatalf("open 1: %s", err)
			}
			for i := int64(1); i <= tc.appends; i++ {
				if err := db.Append(item{ID: i}); err != nil {
					t.Fatalf("append %d: %s", i, err)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close 1: %s", err)
			}

			db, err = ring.Open[item](p, ring.Records(tc.capacity))
			if err != nil {
				t.Fatalf("open 2: %s", err)
			}

			wantCount := min(tc.appends, tc.capacity)
			var got []int64
			for rec, err := range db.Scan() {
				if err != nil {
					t.Fatalf("scan after reopen: %s", err)
				}
				got = append(got, rec.ID)
			}
			if int64(len(got)) != wantCount {
				t.Fatalf("after reopen: want %d records; got %d (%v)", wantCount, len(got), got)
			}
			for i, id := range got {
				want := tc.appends - int64(i)
				if id != want {
					t.Fatalf("after reopen idx %d: want %d; got %d", i, want, id)
				}
			}

			// Append more records after reopen and verify sequence continuity and cursor placement.
			const extra = int64(3)
			for i := int64(1); i <= extra; i++ {
				if err := db.Append(item{ID: tc.appends + i}); err != nil {
					t.Fatalf("append after reopen %d: %s", i, err)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close 2: %s", err)
			}

			// Reopen a second time to verify the post-recovery appends also persisted cleanly.
			db, err = ring.Open[item](p, ring.Records(tc.capacity))
			if err != nil {
				t.Fatalf("open 3: %s", err)
			}
			defer db.Close()

			total := tc.appends + extra
			wantTotalCount := min(total, tc.capacity)
			var gotAfter []int64
			for rec, err := range db.Scan() {
				if err != nil {
					t.Fatalf("scan after 2nd reopen: %s", err)
				}
				gotAfter = append(gotAfter, rec.ID)
			}
			if int64(len(gotAfter)) != wantTotalCount {
				t.Fatalf("after 2nd reopen: want %d records; got %d (%v)", wantTotalCount, len(gotAfter), gotAfter)
			}
			for i, id := range gotAfter {
				want := total - int64(i)
				if id != want {
					t.Fatalf("after 2nd reopen idx %d: want %d; got %d", i, want, id)
				}
			}
		})
	}
}

func TestConcurrentAppendAndScan(t *testing.T) {
	db, err := ring.Open[item](path.Join(t.TempDir(), "concurrent.db"), ring.Records(512))
	if err != nil {
		t.Fatalf("open: %s", err)
	}
	defer db.Close()

	const writers = 4
	const writesPerWriter = 1000
	const readers = 4

	var wg sync.WaitGroup
	done := make(chan struct{})

	for w := range writers {
		wg.Add(1)
		go func(base int64) {
			defer wg.Done()
			for i := int64(1); i <= writesPerWriter; i++ {
				if err := db.Append(item{ID: base + i}); err != nil {
					t.Errorf("append: %s", err)
					return
				}
			}
		}(int64(w) * writesPerWriter)
	}

	var readerWG sync.WaitGroup
	for range readers {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				var cur ring.Cursor
				var prevSeq uint64
				for _, err := range db.Scan(ring.From(&cur)) {
					if err != nil {
						if errors.Is(err, ring.ErrLapped) {
							break
						}
						t.Errorf("scan: %s", err)
						return
					}
					if prevSeq != 0 && cur.Seq != prevSeq-1 {
						t.Errorf("non-contiguous seq: prev=%d cur=%d", prevSeq, cur.Seq)
						return
					}
					prevSeq = cur.Seq
				}
			}
		}()
	}

	wg.Wait()
	close(done)
	readerWG.Wait()
}

func TestLockSameProcess(t *testing.T) {
	p := path.Join(t.TempDir(), "lock.db")
	db, err := ring.Open[item](p, ring.Records(16))
	if err != nil {
		t.Fatalf("open 1: %s", err)
	}

	if db2, err := ring.Open[item](p, ring.Records(16)); !errors.Is(err, ring.ErrLocked) {
		if db2 != nil {
			db2.Close()
		}
		db.Close()
		t.Fatalf("open 2: want ErrLocked; got %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close 1: %s", err)
	}

	db2, err := ring.Open[item](p, ring.Records(16))
	if err != nil {
		t.Fatalf("open after close: %s", err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("close 2: %s", err)
	}
}

func TestLockReleasedOnOpenError(t *testing.T) {
	type otherItem struct {
		Name ring.Str32
	}

	p := path.Join(t.TempDir(), "mismatch.db")
	db, err := ring.Open[item](p, ring.Records(16))
	if err != nil {
		t.Fatalf("open 1: %s", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close 1: %s", err)
	}

	if dbBad, err := ring.Open[otherItem](p, ring.Records(16)); err == nil {
		dbBad.Close()
		t.Fatalf("expected header mismatch error")
	} else if errors.Is(err, ring.ErrLocked) {
		t.Fatalf("unexpected ErrLocked on header mismatch: %v", err)
	}

	db2, err := ring.Open[item](p, ring.Records(16))
	if err != nil {
		t.Fatalf("reopen after error: %s", err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("close 2: %s", err)
	}
}

func TestDestroy(t *testing.T) {
	p := path.Join(t.TempDir(), "destroy.db")
	db, err := ring.Open[item](p, ring.Records(16))
	if err != nil {
		t.Fatalf("open: %s", err)
	}

	if err := db.Destroy(); err != nil {
		t.Fatalf("destroy: %s", err)
	}
	if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("want ErrNotExist after destroy; got %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close after destroy: %s", err)
	}
	if err := db.Destroy(); !errors.Is(err, ring.ErrClosed) {
		t.Fatalf("destroy after destroy: want ErrClosed; got %v", err)
	}

	db2, err := ring.Open[item](p, ring.Records(16))
	if err != nil {
		t.Fatalf("open 2: %s", err)
	}
	if err := db2.Close(); err != nil {
		t.Fatalf("close 2: %s", err)
	}
	if err := db2.Destroy(); !errors.Is(err, ring.ErrClosed) {
		t.Fatalf("destroy after close: want ErrClosed; got %v", err)
	}
}

func TestLockSubprocessHelper(t *testing.T) {
	p := os.Getenv("RING_TEST_LOCK_PATH")
	if p == "" {
		return
	}
	switch mode := os.Getenv("RING_TEST_LOCK_MODE"); mode {
	case "try":
		db, err := ring.Open[item](p, ring.Records(16))
		if err == nil {
			db.Close()
			t.Fatalf("expected ErrLocked; open succeeded")
		}
		if !errors.Is(err, ring.ErrLocked) {
			t.Fatalf("want ErrLocked; got %v", err)
		}
	case "hold":
		db, err := ring.Open[item](p, ring.Records(16))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()
		fmt.Println("ready")
		select {}
	default:
		t.Fatalf("unknown RING_TEST_LOCK_MODE: %q", mode)
	}
}

func TestLockAcrossProcesses(t *testing.T) {
	t.Run("parent holds lock, child gets ErrLocked", func(t *testing.T) {
		p := path.Join(t.TempDir(), "parent_lock.db")
		db, err := ring.Open[item](p, ring.Records(16))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		cmd := exec.Command(os.Args[0], "-test.run=^TestLockSubprocessHelper$")
		cmd.Env = append(os.Environ(),
			"RING_TEST_LOCK_PATH="+p,
			"RING_TEST_LOCK_MODE=try",
		)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("child failed: %v\n%s", err, out)
		}
	})

	t.Run("child holds lock, SIGKILL releases lock", func(t *testing.T) {
		p := path.Join(t.TempDir(), "child_lock.db")
		cmd := exec.Command(os.Args[0], "-test.run=^TestLockSubprocessHelper$")
		cmd.Env = append(os.Environ(),
			"RING_TEST_LOCK_PATH="+p,
			"RING_TEST_LOCK_MODE=hold",
		)
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatalf("stdout pipe: %s", err)
		}
		var stderr bytes.Buffer
		cmd.Stderr = &stderr

		if err := cmd.Start(); err != nil {
			t.Fatalf("start child: %s", err)
		}
		defer func() {
			if cmd.Process != nil && cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		}()

		ready := false
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			if scanner.Text() == "ready" {
				ready = true
				break
			}
		}
		if err := scanner.Err(); err != nil {
			t.Fatalf("read child stdout: %s (stderr: %s)", err, stderr.String())
		}
		if !ready {
			waitErr := cmd.Wait()
			t.Fatalf("child exited before ready (%v): %s", waitErr, stderr.String())
		}

		if db, err := ring.Open[item](p, ring.Records(16)); !errors.Is(err, ring.ErrLocked) {
			if db != nil {
				db.Close()
			}
			t.Fatalf("parent open while child holds lock: want ErrLocked; got %v", err)
		}

		if err := cmd.Process.Kill(); err != nil {
			t.Fatalf("kill child: %s", err)
		}
		_ = cmd.Wait()

		// On Linux, MAP_SHARED VMAs hold a struct file reference whose fput (and
		// thus flock release) can finish asynchronously shortly after wait
		// returns, especially under -race.
		var db *ring.DB[item]
		deadline := time.Now().Add(2 * time.Second)
		for {
			db, err = ring.Open[item](p, ring.Records(16))
			if err == nil {
				break
			}
			if !errors.Is(err, ring.ErrLocked) {
				t.Fatalf("parent open after child SIGKILL: %s", err)
			}
			if time.Now().After(deadline) {
				t.Fatalf("parent open after child SIGKILL: timed out waiting for lock release: %s", err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close: %s", err)
		}
	})
}

func TestOpenOverwrite(t *testing.T) {
	type largerItem struct {
		ID   int64
		Name ring.Str64
	}
	type smallerItem struct {
		Val int32
	}

	t.Run("larger then smaller type overwrites and persists", func(t *testing.T) {
		p := path.Join(t.TempDir(), "overwrite.db")
		const capacity = 16

		db1, err := ring.Open[item](p, ring.Records(capacity))
		if err != nil {
			t.Fatalf("open initial: %s", err)
		}
		for i := int64(1); i <= 5; i++ {
			if err := db1.Append(item{ID: i}); err != nil {
				t.Fatalf("append initial: %s", err)
			}
		}
		if err := db1.Close(); err != nil {
			t.Fatalf("close initial: %s", err)
		}

		// Reopen with larger type and overwrite option.
		db2, err := ring.Open[largerItem](p, ring.Records(capacity), ring.Overwrite())
		if err != nil {
			t.Fatalf("open larger with overwrite: %s", err)
		}
		for rec, err := range db2.Scan() {
			t.Fatalf("expected empty scan after overwrite; got rec=%+v err=%v", rec, err)
		}
		if err := db2.Append(largerItem{ID: 42, Name: ring.MakeStr64("alice")}); err != nil {
			t.Fatalf("append larger: %s", err)
		}
		if err := db2.Close(); err != nil {
			t.Fatalf("close larger: %s", err)
		}

		fiLarger, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat larger: %s", err)
		}

		// Reopen with larger type WITHOUT overwrite option to verify persistence.
		db2Reopen, err := ring.Open[largerItem](p, ring.Records(capacity))
		if err != nil {
			t.Fatalf("reopen larger without option: %s", err)
		}
		var gotLarger []largerItem
		for rec, err := range db2Reopen.Scan() {
			if err != nil {
				t.Fatalf("scan larger: %s", err)
			}
			gotLarger = append(gotLarger, rec)
		}
		if err := db2Reopen.Close(); err != nil {
			t.Fatalf("close larger reopen: %s", err)
		}
		if len(gotLarger) != 1 || gotLarger[0].ID != 42 || gotLarger[0].Name.String() != "alice" {
			t.Fatalf("unexpected larger records: %+v", gotLarger)
		}

		// Reopen with smaller type and overwrite option.
		db3, err := ring.Open[smallerItem](p, ring.Records(capacity), ring.Overwrite())
		if err != nil {
			t.Fatalf("open smaller with overwrite: %s", err)
		}
		for rec, err := range db3.Scan() {
			t.Fatalf("expected empty scan after smaller overwrite; got rec=%+v err=%v", rec, err)
		}
		if err := db3.Append(smallerItem{Val: 99}); err != nil {
			t.Fatalf("append smaller: %s", err)
		}
		if err := db3.Close(); err != nil {
			t.Fatalf("close smaller: %s", err)
		}

		fiSmaller, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat smaller: %s", err)
		}
		if fiSmaller.Size() >= fiLarger.Size() {
			t.Fatalf("expected smaller file size after truncate: smaller=%d larger=%d", fiSmaller.Size(), fiLarger.Size())
		}

		db3Reopen, err := ring.Open[smallerItem](p, ring.Records(capacity))
		if err != nil {
			t.Fatalf("reopen smaller without option: %s", err)
		}
		defer db3Reopen.Close()
		var gotSmaller []smallerItem
		for rec, err := range db3Reopen.Scan() {
			if err != nil {
				t.Fatalf("scan smaller: %s", err)
			}
			gotSmaller = append(gotSmaller, rec)
		}
		if len(gotSmaller) != 1 || gotSmaller[0].Val != 99 {
			t.Fatalf("unexpected smaller records: %+v", gotSmaller)
		}
	})

	t.Run("matching hash preserves existing records", func(t *testing.T) {
		p := path.Join(t.TempDir(), "preserve.db")
		db, err := ring.Open[item](p, ring.Records(16))
		if err != nil {
			t.Fatalf("open 1: %s", err)
		}
		for i := int64(1); i <= 3; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close 1: %s", err)
		}

		db2, err := ring.Open[item](p, ring.Records(16), ring.Overwrite())
		if err != nil {
			t.Fatalf("open 2: %s", err)
		}
		defer db2.Close()

		var got []int64
		for rec, err := range db2.Scan() {
			if err != nil {
				t.Fatalf("scan: %s", err)
			}
			got = append(got, rec.ID)
		}
		want := []int64{3, 2, 1}
		if len(got) != len(want) {
			t.Fatalf("want %v; got %v", want, got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("want %v; got %v", want, got)
			}
		}
	})

	t.Run("wrong magic and short files", func(t *testing.T) {
		cases := []struct {
			name    string
			content []byte
		}{
			{name: "wrong_magic", content: []byte("not a ring database file")},
			{name: "short_file", content: []byte("abc")},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				p := path.Join(t.TempDir(), tc.name+".db")
				if err := os.WriteFile(p, tc.content, 0600); err != nil {
					t.Fatalf("write file: %s", err)
				}

				// Without Overwrite, opening fails and leaves file untouched.
				if db, err := ring.Open[item](p, ring.Records(16)); err == nil {
					db.Close()
					t.Fatalf("expected error opening %s without Overwrite", tc.name)
				}
				got, err := os.ReadFile(p)
				if err != nil {
					t.Fatalf("read file: %s", err)
				}
				if !bytes.Equal(got, tc.content) {
					t.Fatalf("file was modified without Overwrite: got %q, want %q", got, tc.content)
				}

				// With Overwrite, opening succeeds and initializes an empty DB.
				db, err := ring.Open[item](p, ring.Records(16), ring.Overwrite())
				if err != nil {
					t.Fatalf("open %s with Overwrite: %s", tc.name, err)
				}
				for rec, err := range db.Scan() {
					t.Fatalf("expected empty scan after overwrite; got rec=%+v err=%v", rec, err)
				}
				if err := db.Append(item{ID: 77}); err != nil {
					t.Fatalf("append: %s", err)
				}
				if err := db.Close(); err != nil {
					t.Fatalf("close: %s", err)
				}

				// Reopening without Overwrite recovers the appended record.
				db2, err := ring.Open[item](p, ring.Records(16))
				if err != nil {
					t.Fatalf("reopen %s: %s", tc.name, err)
				}
				defer db2.Close()
				var recs []int64
				for rec, err := range db2.Scan() {
					if err != nil {
						t.Fatalf("scan: %s", err)
					}
					recs = append(recs, rec.ID)
				}
				if len(recs) != 1 || recs[0] != 77 {
					t.Fatalf("unexpected records after reopen: %v", recs)
				}
			})
		}
	})

	t.Run("locked db is not overwritten", func(t *testing.T) {
		p := path.Join(t.TempDir(), "locked.db")
		db, err := ring.Open[item](p, ring.Records(16))
		if err != nil {
			t.Fatalf("open 1: %s", err)
		}
		defer db.Close()
		if err := db.Append(item{ID: 7}); err != nil {
			t.Fatalf("append: %s", err)
		}

		if db2, err := ring.Open[largerItem](p, ring.Records(16), ring.Overwrite()); !errors.Is(err, ring.ErrLocked) {
			if db2 != nil {
				db2.Close()
			}
			t.Fatalf("want ErrLocked; got %v", err)
		}

		var got []int64
		for rec, err := range db.Scan() {
			if err != nil {
				t.Fatalf("scan: %s", err)
			}
			got = append(got, rec.ID)
		}
		if len(got) != 1 || got[0] != 7 {
			t.Fatalf("open db data altered: got %v", got)
		}
	})

	t.Run("hash mismatch without option leaves file unmodified", func(t *testing.T) {
		p := path.Join(t.TempDir(), "no_overwrite.db")
		db, err := ring.Open[item](p, ring.Records(16))
		if err != nil {
			t.Fatalf("open 1: %s", err)
		}
		if err := db.Append(item{ID: 11}); err != nil {
			t.Fatalf("append: %s", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close 1: %s", err)
		}

		fiBefore, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat before: %s", err)
		}

		if dbBad, err := ring.Open[largerItem](p, ring.Records(16)); err == nil {
			dbBad.Close()
			t.Fatalf("expected hash mismatch error")
		}

		fiAfter, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat after: %s", err)
		}
		if fiAfter.Size() != fiBefore.Size() {
			t.Fatalf("file size changed on failed open: before=%d after=%d", fiBefore.Size(), fiAfter.Size())
		}

		db2, err := ring.Open[item](p, ring.Records(16))
		if err != nil {
			t.Fatalf("reopen original: %s", err)
		}
		defer db2.Close()

		var got []int64
		for rec, err := range db2.Scan() {
			if err != nil {
				t.Fatalf("scan: %s", err)
			}
			got = append(got, rec.ID)
		}
		if len(got) != 1 || got[0] != 11 {
			t.Fatalf("original data lost: got %v", got)
		}
	})

	t.Run("nil option is ignored", func(t *testing.T) {
		p := path.Join(t.TempDir(), "nil_opt.db")
		db, err := ring.Open[item](p, ring.Records(16), nil)
		if err != nil {
			t.Fatalf("open with nil option: %s", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close: %s", err)
		}
	})
}

func TestOpenCapacity(t *testing.T) {
	// header is 8 bytes; record[item] is 16 bytes (seq uint64 + ID int64).
	t.Run("Bytes exact multiple", func(t *testing.T) {
		p := path.Join(t.TempDir(), "bytes_exact.db")
		db, err := ring.Open[item](p, ring.Bytes(168)) // 8 + 10*16
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		for i := int64(1); i <= 15; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		var got []int64
		for rec, err := range db.Scan() {
			if err != nil {
				t.Fatalf("scan: %s", err)
			}
			got = append(got, rec.ID)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close: %s", err)
		}

		want := []int64{15, 14, 13, 12, 11, 10, 9, 8, 7, 6}
		if len(got) != len(want) {
			t.Fatalf("want %v; got %v", want, got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("want %v; got %v", want, got)
			}
		}

		fi, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat: %s", err)
		}
		if fi.Size() != 168 {
			t.Fatalf("want file size 168; got %d", fi.Size())
		}

		// Reopen with equivalent Records(10) recovers the same records.
		db2, err := ring.Open[item](p, ring.Records(10))
		if err != nil {
			t.Fatalf("reopen with Records(10): %s", err)
		}
		defer db2.Close()
		var got2 []int64
		for rec, err := range db2.Scan() {
			if err != nil {
				t.Fatalf("scan 2: %s", err)
			}
			got2 = append(got2, rec.ID)
		}
		if len(got2) != len(want) {
			t.Fatalf("reopen want %v; got %v", want, got2)
		}
		for i := range want {
			if got2[i] != want[i] {
				t.Fatalf("reopen want %v; got %v", want, got2)
			}
		}
	})

	t.Run("Bytes non-exact multiple floors down", func(t *testing.T) {
		p := path.Join(t.TempDir(), "bytes_floor.db")
		db, err := ring.Open[item](p, ring.Bytes(175)) // fits 10 records = 168 bytes
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		for i := int64(1); i <= 12; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}
		var count int
		for _, err := range db.Scan() {
			if err != nil {
				t.Fatalf("scan: %s", err)
			}
			count++
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close: %s", err)
		}
		if count != 10 {
			t.Fatalf("want 10 records; got %d", count)
		}
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat: %s", err)
		}
		if fi.Size() != 168 || fi.Size() > 175 {
			t.Fatalf("want file size 168 <= 175; got %d", fi.Size())
		}
	})

	t.Run("Bytes minimum valid capacity", func(t *testing.T) {
		p := path.Join(t.TempDir(), "bytes_min.db")
		db, err := ring.Open[item](p, ring.Bytes(24)) // 8 + 1*16
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		for i := int64(1); i <= 3; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}
		var got []int64
		for rec, err := range db.Scan() {
			if err != nil {
				t.Fatalf("scan: %s", err)
			}
			got = append(got, rec.ID)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close: %s", err)
		}
		if len(got) != 1 || got[0] != 3 {
			t.Fatalf("want [3]; got %v", got)
		}
		fi, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat: %s", err)
		}
		if fi.Size() != 24 {
			t.Fatalf("want file size 24; got %d", fi.Size())
		}
	})

	t.Run("invalid capacities fail without creating file", func(t *testing.T) {
		cases := []struct {
			name string
			cap  ring.Capacity
		}{
			{name: "zero_value", cap: ring.Capacity{}},
			{name: "records_zero", cap: ring.Records(0)},
			{name: "records_negative", cap: ring.Records(-1)},
			{name: "bytes_zero", cap: ring.Bytes(0)},
			{name: "bytes_negative", cap: ring.Bytes(-1)},
			{name: "bytes_header_only", cap: ring.Bytes(8)},
			{name: "bytes_less_than_one_record", cap: ring.Bytes(23)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				p := path.Join(t.TempDir(), tc.name+".db")
				if db, err := ring.Open[item](p, tc.cap); err == nil {
					db.Close()
					t.Fatalf("expected error for %s", tc.name)
				}
				if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("expected file not to exist for %s; got stat err=%v", tc.name, err)
				}
			})
		}
	})

	t.Run("capacity mismatch on reopen", func(t *testing.T) {
		p := path.Join(t.TempDir(), "cap_mismatch.db")
		db, err := ring.Open[item](p, ring.Records(16))
		if err != nil {
			t.Fatalf("open initial: %s", err)
		}
		if err := db.Append(item{ID: 55}); err != nil {
			t.Fatalf("append: %s", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close initial: %s", err)
		}

		fiOrig, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat orig: %s", err)
		}

		// Reopen with larger and smaller capacities without Overwrite must fail and preserve file.
		for _, wrongCap := range []ring.Capacity{ring.Records(32), ring.Records(8)} {
			if dbBad, err := ring.Open[item](p, wrongCap); err == nil {
				dbBad.Close()
				t.Fatalf("expected error reopening with wrong capacity %+v", wrongCap)
			}
			fiAfter, err := os.Stat(p)
			if err != nil {
				t.Fatalf("stat after: %s", err)
			}
			if fiAfter.Size() != fiOrig.Size() {
				t.Fatalf("file size changed on failed reopen: want %d; got %d", fiOrig.Size(), fiAfter.Size())
			}
		}

		// Original record is still intact.
		dbCheck, err := ring.Open[item](p, ring.Records(16))
		if err != nil {
			t.Fatalf("reopen original: %s", err)
		}
		var orig []int64
		for rec, err := range dbCheck.Scan() {
			if err != nil {
				t.Fatalf("scan original: %s", err)
			}
			orig = append(orig, rec.ID)
		}
		if err := dbCheck.Close(); err != nil {
			t.Fatalf("close check: %s", err)
		}
		if len(orig) != 1 || orig[0] != 55 {
			t.Fatalf("original record lost: got %v", orig)
		}

		// Reopen with larger capacity and Overwrite.
		dbLarger, err := ring.Open[item](p, ring.Records(32), ring.Overwrite())
		if err != nil {
			t.Fatalf("open larger with overwrite: %s", err)
		}
		for rec, err := range dbLarger.Scan() {
			t.Fatalf("expected empty scan after larger overwrite; got rec=%+v err=%v", rec, err)
		}
		if err := dbLarger.Append(item{ID: 88}); err != nil {
			t.Fatalf("append larger: %s", err)
		}
		if err := dbLarger.Close(); err != nil {
			t.Fatalf("close larger: %s", err)
		}
		fiLarger, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat larger: %s", err)
		}
		if fiLarger.Size() != 8+32*16 {
			t.Fatalf("want larger size %d; got %d", 8+32*16, fiLarger.Size())
		}

		// Reopen at new larger capacity without Overwrite recovers new record.
		dbLargerReopen, err := ring.Open[item](p, ring.Records(32))
		if err != nil {
			t.Fatalf("reopen larger: %s", err)
		}
		var gotLarger []int64
		for rec, err := range dbLargerReopen.Scan() {
			if err != nil {
				t.Fatalf("scan larger: %s", err)
			}
			gotLarger = append(gotLarger, rec.ID)
		}
		if err := dbLargerReopen.Close(); err != nil {
			t.Fatalf("close larger reopen: %s", err)
		}
		if len(gotLarger) != 1 || gotLarger[0] != 88 {
			t.Fatalf("want [88]; got %v", gotLarger)
		}

		// Reopen with smaller capacity and Overwrite.
		dbSmaller, err := ring.Open[item](p, ring.Records(8), ring.Overwrite())
		if err != nil {
			t.Fatalf("open smaller with overwrite: %s", err)
		}
		for rec, err := range dbSmaller.Scan() {
			t.Fatalf("expected empty scan after smaller overwrite; got rec=%+v err=%v", rec, err)
		}
		if err := dbSmaller.Append(item{ID: 99}); err != nil {
			t.Fatalf("append smaller: %s", err)
		}
		if err := dbSmaller.Close(); err != nil {
			t.Fatalf("close smaller: %s", err)
		}
		fiSmaller, err := os.Stat(p)
		if err != nil {
			t.Fatalf("stat smaller: %s", err)
		}
		if fiSmaller.Size() != 8+8*16 {
			t.Fatalf("want smaller size %d; got %d", 8+8*16, fiSmaller.Size())
		}

		dbSmallerReopen, err := ring.Open[item](p, ring.Records(8))
		if err != nil {
			t.Fatalf("reopen smaller: %s", err)
		}
		defer dbSmallerReopen.Close()
		var gotSmaller []int64
		for rec, err := range dbSmallerReopen.Scan() {
			if err != nil {
				t.Fatalf("scan smaller: %s", err)
			}
			gotSmaller = append(gotSmaller, rec.ID)
		}
		if len(gotSmaller) != 1 || gotSmaller[0] != 99 {
			t.Fatalf("want [99]; got %v", gotSmaller)
		}
	})
}

func TestScanForward(t *testing.T) {
	t.Run("empty, single, unwrapped, wrapped and multi-chunk", func(t *testing.T) {
		emptyDB, err := ring.Open[item](path.Join(t.TempDir(), "fwd_empty.db"), ring.Records(16))
		if err != nil {
			t.Fatalf("open empty: %s", err)
		}
		defer emptyDB.Close()

		for rec, err := range emptyDB.Scan(ring.Forward()) {
			t.Fatalf("expected empty forward scan; got rec=%+v err=%v", rec, err)
		}

		if err := emptyDB.Append(item{ID: 42}); err != nil {
			t.Fatalf("append single: %s", err)
		}
		var single []int64
		for rec, err := range emptyDB.Scan(ring.Forward()) {
			if err != nil {
				t.Fatalf("single forward scan: %s", err)
			}
			single = append(single, rec.ID)
		}
		if len(single) != 1 || single[0] != 42 {
			t.Fatalf("single: want [42]; got %v", single)
		}

		const capacity = 150
		const total = 220
		db, err := ring.Open[item](path.Join(t.TempDir(), "fwd_wrap.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= total; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}

		var got []int64
		for rec, err := range db.Scan(ring.Forward()) {
			if err != nil {
				t.Fatalf("forward scan: %s", err)
			}
			got = append(got, rec.ID)
		}
		if len(got) != capacity {
			t.Fatalf("want %d records; got %d", capacity, len(got))
		}
		oldest := int64(total - capacity + 1)
		for i, id := range got {
			want := oldest + int64(i)
			if id != want {
				t.Fatalf("index %d: want %d; got %d", i, want, id)
			}
		}
	})

	t.Run("limit", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "fwd_limit.db"), ring.Records(200))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 100; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}

		cases := []struct {
			limit int
			want  int
		}{
			{-1, 0},
			{0, 0},
			{5, 5},
			{80, 80},
			{500, 100},
		}
		for _, tc := range cases {
			var got []int64
			for rec, err := range db.Scan(ring.Forward(), ring.Limit(tc.limit)) {
				if err != nil {
					t.Fatalf("limit=%d: %s", tc.limit, err)
				}
				got = append(got, rec.ID)
			}
			if len(got) != tc.want {
				t.Fatalf("limit=%d: want %d records; got %d", tc.limit, tc.want, len(got))
			}
			for i, id := range got {
				want := int64(i + 1)
				if id != want {
					t.Fatalf("limit=%d idx=%d: want %d; got %d", tc.limit, i, want, id)
				}
			}
		}
	})

	t.Run("cursor pagination and incremental polling", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "fwd_page.db"), ring.Records(16))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 7; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}

		var cur ring.Cursor
		var all []int64
		for range 4 {
			var page []int64
			for rec, err := range db.Scan(ring.Forward(), ring.Limit(3), ring.From(&cur)) {
				if err != nil {
					t.Fatalf("scan: %s", err)
				}
				page = append(page, rec.ID)
			}
			all = append(all, page...)
		}

		want := []int64{1, 2, 3, 4, 5, 6, 7}
		if len(all) != len(want) {
			t.Fatalf("want %v; got %v", want, all)
		}
		for i := range want {
			if all[i] != want[i] {
				t.Fatalf("want %v; got %v", want, all)
			}
		}
		if cur.Seq != 7 {
			t.Fatalf("want cursor seq 7; got %d", cur.Seq)
		}

		// Appending more resumes cleanly from cur.Seq = 7.
		for i := int64(8); i <= 10; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}
		var next []int64
		for rec, err := range db.Scan(ring.Forward(), ring.From(&cur)) {
			if err != nil {
				t.Fatalf("poll: %s", err)
			}
			next = append(next, rec.ID)
		}
		wantNext := []int64{8, 9, 10}
		if len(next) != len(wantNext) || cur.Seq != 10 {
			t.Fatalf("want %v cur=10; got %v cur=%d", wantNext, next, cur.Seq)
		}
		for i := range wantNext {
			if next[i] != wantNext[i] {
				t.Fatalf("want %v; got %v", wantNext, next)
			}
		}
	})

	t.Run("exact retention boundary and caught-up cursor", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "fwd_bounds.db"), ring.Records(10))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 20; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		// Retained: 11..20. Cursor at 10 -> nextSeq 11 == currentOldest -> no lap.
		cur := ring.Cursor{Seq: 10}
		var got []int64
		for rec, err := range db.Scan(ring.Forward(), ring.From(&cur)) {
			if err != nil {
				t.Fatalf("cur=10: %s", err)
			}
			got = append(got, rec.ID)
		}
		if len(got) != 10 || got[0] != 11 || got[9] != 20 || cur.Seq != 20 {
			t.Fatalf("cur=10: got %v cur=%d", got, cur.Seq)
		}

		// Cursor at 9 -> nextSeq 10 < currentOldest (11) -> ErrLapped, cursor preserved.
		lappedCur := ring.Cursor{Seq: 9}
		var lapped bool
		var count int
		for _, err := range db.Scan(ring.Forward(), ring.From(&lappedCur)) {
			if errors.Is(err, ring.ErrLapped) {
				lapped = true
			} else if err != nil {
				t.Fatalf("unexpected err: %s", err)
			} else {
				count++
			}
		}
		if !lapped || count != 0 || lappedCur.Seq != 9 {
			t.Fatalf("cur=9: want lapped=true count=0 seq=9; got lapped=%v count=%d seq=%d", lapped, count, lappedCur.Seq)
		}

		// Cursor >= headSeq returns empty cleanly without error or overflow.
		for _, seq := range []uint64{20, 21, math.MaxUint64} {
			c := ring.Cursor{Seq: seq}
			for rec, err := range db.Scan(ring.Forward(), ring.From(&c)) {
				t.Fatalf("cur=%d: expected empty; got rec=%+v err=%v", seq, rec, err)
			}
			if c.Seq != seq {
				t.Fatalf("cur=%d: expected unchanged cursor; got %d", seq, c.Seq)
			}
		}
	})

	t.Run("mid-scan lap, early break, and snapshot under appends", func(t *testing.T) {
		const capacity = 100
		db, err := ring.Open[item](path.Join(t.TempDir(), "fwd_mid.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= capacity; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append: %s", err)
			}
		}

		// Appends during scan do not extend past initial headSeq snapshot, and
		// overwriting past nextSeq triggers ErrLapped on chunk 2.
		var cur ring.Cursor
		var count int
		var lapped bool
		for _, err := range db.Scan(ring.Forward(), ring.From(&cur)) {
			if err != nil {
				if errors.Is(err, ring.ErrLapped) {
					lapped = true
					break
				}
				t.Fatalf("unexpected err: %s", err)
			}
			count++
			if count == 1 {
				// Overwrite 1..65 so currentOldest becomes 66 > nextSeq (65).
				for i := int64(capacity + 1); i <= capacity+65; i++ {
					if err := db.Append(item{ID: i}); err != nil {
						t.Fatalf("append inside scan: %s", err)
					}
				}
			}
		}
		if !lapped || count != 64 || cur.Seq != 64 {
			t.Fatalf("mid-scan lap: want lapped=true count=64 cur=64; got lapped=%v count=%d cur=%d", lapped, count, cur.Seq)
		}

		// Retained is now 66..165. Snapshot stops at 165 even if more records are appended,
		// and early break on chunk 1 avoids lap even if oldest is overwritten.
		var got []int64
		for rec, err := range db.Scan(ring.Forward()) {
			if err != nil {
				t.Fatalf("unexpected err: %s", err)
			}
			got = append(got, rec.ID)
			if len(got) == 1 {
				for i := int64(166); i <= 240; i++ {
					if err := db.Append(item{ID: i}); err != nil {
						t.Fatalf("append: %s", err)
					}
				}
			}
			if len(got) == 5 {
				break
			}
		}
		want := []int64{66, 67, 68, 69, 70}
		if len(got) != len(want) {
			t.Fatalf("want %v; got %v", want, got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("want %v; got %v", want, got)
			}
		}

		// Snapshot termination: scan stops at current headSeq (240) even when
		// more records are appended during iteration.
		var snap []int64
		appended := false
		for rec, err := range db.Scan(ring.Forward()) {
			if err != nil {
				t.Fatalf("snapshot scan: %s", err)
			}
			snap = append(snap, rec.ID)
			if !appended {
				appended = true
				for i := int64(241); i <= 250; i++ {
					if err := db.Append(item{ID: i}); err != nil {
						t.Fatalf("append: %s", err)
					}
				}
			}
		}
		if len(snap) != capacity || snap[0] != 141 || snap[len(snap)-1] != 240 {
			t.Fatalf("snapshot: want 141..240 (len=%d); got len=%d first=%d last=%d", capacity, len(snap), snap[0], snap[len(snap)-1])
		}
	})

	t.Run("closed db yields ErrClosed", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "fwd_closed.db"), ring.Records(16))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		if err := db.Append(item{ID: 1}); err != nil {
			t.Fatalf("append: %s", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close: %s", err)
		}
		for _, opts := range [][]ring.ReadOption{
			{ring.Forward()},
			{ring.Forward(), ring.Limit(0)},
		} {
			var sawClosed bool
			for _, err := range db.Scan(opts...) {
				if errors.Is(err, ring.ErrClosed) {
					sawClosed = true
				} else {
					t.Fatalf("want ErrClosed; got %v", err)
				}
			}
			if !sawClosed {
				t.Fatalf("expected ErrClosed")
			}
		}
	})
}

func TestTail(t *testing.T) {
	t.Run("default starts from head on empty and non-empty db", func(t *testing.T) {
		for _, prefill := range []int64{0, 5} {
			db, err := ring.Open[item](path.Join(t.TempDir(), fmt.Sprintf("tail_default_%d.db", prefill)), ring.Records(16))
			if err != nil {
				t.Fatalf("open: %s", err)
			}
			defer db.Close()

			for i := int64(1); i <= prefill; i++ {
				if err := db.Append(item{ID: i}); err != nil {
					t.Fatalf("prefill %d: %s", i, err)
				}
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			gotCh := make(chan int64, 16)
			errCh := make(chan error, 1)
			var cur ring.Cursor
			go func() {
				for rec, err := range db.Tail(ctx, ring.From(&cur)) {
					if err != nil {
						errCh <- err
						return
					}
					gotCh <- rec.ID
				}
				errCh <- nil
			}()

			// Let Tail enter its wait state before appending.
			time.Sleep(25 * time.Millisecond)

			for i := prefill + 1; i <= prefill+3; i++ {
				if err := db.Append(item{ID: i}); err != nil {
					t.Fatalf("append %d: %s", i, err)
				}
			}

			for i := prefill + 1; i <= prefill+3; i++ {
				select {
				case id := <-gotCh:
					if id != i {
						t.Fatalf("prefill=%d: want ID %d; got %d", prefill, i, id)
					}
				case <-time.After(2 * time.Second):
					t.Fatalf("prefill=%d: timed out waiting for ID %d", prefill, i)
				}
			}

			cancel()
			if err := <-errCh; err != nil {
				t.Fatalf("prefill=%d: tail err: %s", prefill, err)
			}
			if cur.Seq != uint64(prefill+3) {
				t.Fatalf("prefill=%d: want cur.Seq=%d; got %d", prefill, prefill+3, cur.Seq)
			}
		}
	})

	t.Run("Last replays history seamlessly into live appends", func(t *testing.T) {
		const capacity = 128
		db, err := ring.Open[item](path.Join(t.TempDir(), "tail_last.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		// Append 100 records (> scanChunkSize=64) so Last(80) spans two chunks.
		for i := int64(1); i <= 100; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		gotCh := make(chan int64, 128)
		errCh := make(chan error, 1)
		go func() {
			for rec, err := range db.Tail(ctx, ring.Last(80)) {
				if err != nil {
					errCh <- err
					return
				}
				gotCh <- rec.ID
			}
			errCh <- nil
		}()

		// Receive the 80 historical records (21..100).
		for want := int64(21); want <= 100; want++ {
			select {
			case id := <-gotCh:
				if id != want {
					t.Fatalf("hist: want %d; got %d", want, id)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for historical record %d", want)
			}
		}

		// Append future records; must resume at 101 with zero gap or duplicates.
		for i := int64(101); i <= 105; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		for want := int64(101); want <= 105; want++ {
			select {
			case id := <-gotCh:
				if id != want {
					t.Fatalf("live: want %d; got %d", want, id)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for live record %d", want)
			}
		}
		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("tail err: %s", err)
		}
	})

	t.Run("Last clamps to retained and handles empty or non-positive", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "tail_last_clamp.db"), ring.Records(8))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		// Empty DB with Last(5) starts at 1 once records arrive.
		ctx1, cancel1 := context.WithCancel(context.Background())
		var emptyGot []int64
		done1 := make(chan error, 1)
		go func() {
			for rec, err := range db.Tail(ctx1, ring.Last(5), ring.Limit(2)) {
				if err != nil {
					done1 <- err
					return
				}
				emptyGot = append(emptyGot, rec.ID)
			}
			done1 <- nil
		}()
		time.Sleep(20 * time.Millisecond)
		for i := int64(1); i <= 2; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		if err := <-done1; err != nil {
			t.Fatalf("empty Last(5): %s", err)
		}
		cancel1()
		if len(emptyGot) != 2 || emptyGot[0] != 1 || emptyGot[1] != 2 {
			t.Fatalf("empty Last(5): want [1 2]; got %v", emptyGot)
		}

		// Wrap past capacity 8 (retained 5..12) and request Last(100) -> yields 5..12.
		for i := int64(3); i <= 12; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		var clampGot []int64
		for rec, err := range db.Tail(context.Background(), ring.Last(100), ring.Limit(8)) {
			if err != nil {
				t.Fatalf("Last(100): %s", err)
			}
			clampGot = append(clampGot, rec.ID)
		}
		want := []int64{5, 6, 7, 8, 9, 10, 11, 12}
		if len(clampGot) != len(want) {
			t.Fatalf("Last(100): want %v; got %v", want, clampGot)
		}
		for i := range want {
			if clampGot[i] != want[i] {
				t.Fatalf("Last(100): want %v; got %v", want, clampGot)
			}
		}

		// Last(0) / Last(-1) behave as default (wait for future writes).
		nextID := int64(13)
		for _, last := range []int{0, -1} {
			ctx, cancel := context.WithCancel(context.Background())
			ch := make(chan int64, 4)
			done := make(chan error, 1)
			go func() {
				for rec, err := range db.Tail(ctx, ring.Last(last), ring.Limit(1)) {
					if err != nil {
						done <- err
						return
					}
					ch <- rec.ID
				}
				done <- nil
			}()
			time.Sleep(20 * time.Millisecond)
			if err := db.Append(item{ID: nextID}); err != nil {
				t.Fatalf("append %d: %s", nextID, err)
			}
			select {
			case id := <-ch:
				if id != nextID {
					t.Fatalf("Last(%d): want %d; got %d", last, nextID, id)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("Last(%d): timed out", last)
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatalf("Last(%d): %s", last, err)
			}
			nextID++
		}
	})

	t.Run("From resumes, combines with Last, and checks retention boundary", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "tail_from.db"), ring.Records(10))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 15; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		// Retained: 6..15.
		// Non-zero cursor overrides Last(n) and resumes at cur.Seq + 1.
		cur := ring.Cursor{Seq: 12}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		gotCh := make(chan int64, 8)
		errCh := make(chan error, 1)
		go func() {
			for rec, err := range db.Tail(ctx, ring.From(&cur), ring.Last(100)) {
				if err != nil {
					errCh <- err
					return
				}
				gotCh <- rec.ID
			}
			errCh <- nil
		}()

		for want := int64(13); want <= 15; want++ {
			select {
			case id := <-gotCh:
				if id != want {
					t.Fatalf("resume: want %d; got %d", want, id)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for %d", want)
			}
		}

		if err := db.Append(item{ID: 16}); err != nil {
			t.Fatalf("append 16: %s", err)
		}
		select {
		case id := <-gotCh:
			if id != 16 {
				t.Fatalf("live: want 16; got %d", id)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for 16")
		}
		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("tail err: %s", err)
		}
		if cur.Seq != 16 {
			t.Fatalf("want cur.Seq=16; got %d", cur.Seq)
		}

		// Zero cursor + Last(3) falls back to Last(3) (retained 7..16 -> 14..16) and updates cur.Seq.
		var zeroCur ring.Cursor
		var zeroGot []int64
		for rec, err := range db.Tail(context.Background(), ring.From(&zeroCur), ring.Last(3), ring.Limit(3)) {
			if err != nil {
				t.Fatalf("zero cur + Last(3): %s", err)
			}
			zeroGot = append(zeroGot, rec.ID)
		}
		if len(zeroGot) != 3 || zeroGot[0] != 14 || zeroGot[2] != 16 || zeroCur.Seq != 16 {
			t.Fatalf("zero cur + Last(3): want [14 15 16] cur=16; got %v cur=%d", zeroGot, zeroCur.Seq)
		}

		// Exact retention boundary: retained is 7..16.
		// cur.Seq = 6 -> nextSeq = 7 == currentOldest -> succeeds.
		boundCur := ring.Cursor{Seq: 6}
		var boundGot []int64
		for rec, err := range db.Tail(context.Background(), ring.From(&boundCur), ring.Limit(10)) {
			if err != nil {
				t.Fatalf("cur=6: %s", err)
			}
			boundGot = append(boundGot, rec.ID)
		}
		if len(boundGot) != 10 || boundGot[0] != 7 || boundGot[9] != 16 || boundCur.Seq != 16 {
			t.Fatalf("cur=6: got %v cur=%d", boundGot, boundCur.Seq)
		}

		// cur.Seq = 5 -> nextSeq = 6 < currentOldest -> ErrLapped immediately, cursor preserved.
		lappedCur := ring.Cursor{Seq: 5}
		var lapped bool
		for _, err := range db.Tail(context.Background(), ring.From(&lappedCur)) {
			if errors.Is(err, ring.ErrLapped) {
				lapped = true
			} else {
				t.Fatalf("want ErrLapped; got %v", err)
			}
		}
		if !lapped || lappedCur.Seq != 5 {
			t.Fatalf("cur=5: want lapped=true seq=5; got lapped=%v seq=%d", lapped, lappedCur.Seq)
		}

		// math.MaxUint64 waits cleanly until ctx is canceled.
		maxCur := ring.Cursor{Seq: math.MaxUint64}
		ctxMax, cancelMax := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancelMax()
		for rec, err := range db.Tail(ctxMax, ring.From(&maxCur)) {
			t.Fatalf("MaxUint64: expected clean exit on cancel; got rec=%+v err=%v", rec, err)
		}
	})

	t.Run("Limit stops immediately when <= 0", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "tail_limit0.db"), ring.Records(8))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for _, lim := range []int{0, -5} {
			for rec, err := range db.Tail(context.Background(), ring.Limit(lim)) {
				t.Fatalf("limit=%d: expected empty; got rec=%+v err=%v", lim, rec, err)
			}
		}
	})

	t.Run("ErrLapped while waiting and mid-burst", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "tail_lapped.db"), ring.Records(4))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 4; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}

		// Tail from Last(2) (receives 3, 4), then pause before consuming the next
		// chunk while writer appends 6 records (5..10), lapping nextSeq=5.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var cur ring.Cursor
		var got []int64
		var lapped bool
		for rec, err := range db.Tail(ctx, ring.Last(2), ring.From(&cur)) {
			if err != nil {
				if errors.Is(err, ring.ErrLapped) {
					lapped = true
					break
				}
				t.Fatalf("unexpected err: %s", err)
			}
			got = append(got, rec.ID)
			if len(got) == 1 {
				// Overwrite 1..6 while we are only at 3 (nextSeq after chunk will be 5 < 7).
				for i := int64(5); i <= 10; i++ {
					if err := db.Append(item{ID: i}); err != nil {
						t.Fatalf("append %d: %s", i, err)
					}
				}
			}
		}
		if !lapped {
			t.Fatalf("expected ErrLapped mid-burst")
		}
		if len(got) != 2 || got[0] != 3 || got[1] != 4 || cur.Seq != 4 {
			t.Fatalf("want [3 4] cur=4 before lap; got %v cur=%d", got, cur.Seq)
		}
	})

	t.Run("multiple concurrent tailers and race check", func(t *testing.T) {
		const capacity = 256
		const total = 200
		db, err := ring.Open[item](path.Join(t.TempDir(), "tail_multi.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		const tailers = 4
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		ready := make(chan struct{}, tailers)
		var wg sync.WaitGroup
		results := make([][]int64, tailers)
		for idx := range tailers {
			wg.Add(1)
			go func(slot int) {
				defer wg.Done()
				ready <- struct{}{}
				for rec, err := range db.Tail(ctx, ring.Limit(total)) {
					if err != nil {
						t.Errorf("tailer %d: %s", slot, err)
						return
					}
					results[slot] = append(results[slot], rec.ID)
				}
			}(idx)
		}

		for range tailers {
			<-ready
		}
		time.Sleep(25 * time.Millisecond)

		for i := int64(1); i <= total; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
			if i%50 == 0 {
				time.Sleep(5 * time.Millisecond)
			}
		}

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for concurrent tailers")
		}

		for idx := range tailers {
			if len(results[idx]) != total {
				t.Fatalf("tailer %d: want %d records; got %d", idx, total, len(results[idx]))
			}
			for i, id := range results[idx] {
				if id != int64(i+1) {
					t.Fatalf("tailer %d idx %d: want %d; got %d", idx, i, i+1, id)
				}
			}
		}
	})

	t.Run("context cancellation, early break, Close and Destroy", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "tail_lifecycle.db"), ring.Records(16))
		if err != nil {
			t.Fatalf("open: %s", err)
		}

		// Already-canceled context exits immediately without yielding.
		canceledCtx, cancelNow := context.WithCancel(context.Background())
		cancelNow()
		for rec, err := range db.Tail(canceledCtx) {
			t.Fatalf("canceled ctx: expected empty; got rec=%+v err=%v", rec, err)
		}

		// Early break exits cleanly.
		for i := int64(1); i <= 5; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		var broke []int64
		for rec, err := range db.Tail(context.Background(), ring.Last(5)) {
			if err != nil {
				t.Fatalf("early break: %s", err)
			}
			broke = append(broke, rec.ID)
			if len(broke) == 2 {
				break
			}
		}
		if len(broke) != 2 || broke[0] != 1 || broke[1] != 2 {
			t.Fatalf("early break: want [1 2]; got %v", broke)
		}

		// Close wakes waiting Tail and yields ErrClosed.
		errCh := make(chan error, 1)
		go func() {
			for _, err := range db.Tail(context.Background()) {
				errCh <- err
				return
			}
			errCh <- nil
		}()
		time.Sleep(25 * time.Millisecond)
		if err := db.Close(); err != nil {
			t.Fatalf("close: %s", err)
		}
		select {
		case err := <-errCh:
			if !errors.Is(err, ring.ErrClosed) {
				t.Fatalf("close wake: want ErrClosed; got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("close wake: timed out")
		}

		// Tail on already-closed DB yields ErrClosed.
		var sawClosed bool
		for _, err := range db.Tail(context.Background()) {
			if errors.Is(err, ring.ErrClosed) {
				sawClosed = true
			} else {
				t.Fatalf("closed db: want ErrClosed; got %v", err)
			}
		}
		if !sawClosed {
			t.Fatalf("closed db: expected ErrClosed")
		}

		// Destroy also wakes waiting Tail and yields ErrClosed.
		db2, err := ring.Open[item](path.Join(t.TempDir(), "tail_destroy.db"), ring.Records(16))
		if err != nil {
			t.Fatalf("open db2: %s", err)
		}
		errCh2 := make(chan error, 1)
		go func() {
			for _, err := range db2.Tail(context.Background()) {
				errCh2 <- err
				return
			}
			errCh2 <- nil
		}()
		time.Sleep(25 * time.Millisecond)
		if err := db2.Destroy(); err != nil {
			t.Fatalf("destroy: %s", err)
		}
		select {
		case err := <-errCh2:
			if !errors.Is(err, ring.ErrClosed) {
				t.Fatalf("destroy wake: want ErrClosed; got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("destroy wake: timed out")
		}
	})
}
