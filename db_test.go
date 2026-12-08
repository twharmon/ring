package ring_test

import (
	"bufio"
	"bytes"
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
		for rec, err := range db.Scan(ring.WithLimit(tc.limit)) {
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
			for rec, err := range db.Scan(ring.WithLimit(3), ring.WithCursor(&cur)) {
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
		for rec, err := range db.Scan(ring.WithLimit(2), ring.WithCursor(&cur)) {
			if err != nil {
				t.Fatalf("page 1: %s", err)
			}
			got = append(got, rec.ID)
		}
		// Page 2: 8, 7
		for rec, err := range db.Scan(ring.WithLimit(2), ring.WithCursor(&cur)) {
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
		for _, err := range db.Scan(ring.WithLimit(2), ring.WithCursor(&cur)) {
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
		for rec, err := range db.Scan(ring.WithCursor(&cur)) {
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
		for rec, err := range db.Scan(ring.WithCursor(&cur)) {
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
	for rec, err := range db.Scan(ring.WithCursor(&cur)) {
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
				for _, err := range db.Scan(ring.WithCursor(&cur)) {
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
		db2, err := ring.Open[largerItem](p, ring.Records(capacity), ring.WithOverwrite())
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
		db3, err := ring.Open[smallerItem](p, ring.Records(capacity), ring.WithOverwrite())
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

		db2, err := ring.Open[item](p, ring.Records(16), ring.WithOverwrite())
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

				// Without WithOverwrite, opening fails and leaves file untouched.
				if db, err := ring.Open[item](p, ring.Records(16)); err == nil {
					db.Close()
					t.Fatalf("expected error opening %s without WithOverwrite", tc.name)
				}
				got, err := os.ReadFile(p)
				if err != nil {
					t.Fatalf("read file: %s", err)
				}
				if !bytes.Equal(got, tc.content) {
					t.Fatalf("file was modified without WithOverwrite: got %q, want %q", got, tc.content)
				}

				// With WithOverwrite, opening succeeds and initializes an empty DB.
				db, err := ring.Open[item](p, ring.Records(16), ring.WithOverwrite())
				if err != nil {
					t.Fatalf("open %s with WithOverwrite: %s", tc.name, err)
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

				// Reopening without WithOverwrite recovers the appended record.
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

		if db2, err := ring.Open[largerItem](p, ring.Records(16), ring.WithOverwrite()); !errors.Is(err, ring.ErrLocked) {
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

		// Reopen with larger and smaller capacities without WithOverwrite must fail and preserve file.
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

		// Reopen with larger capacity and WithOverwrite.
		dbLarger, err := ring.Open[item](p, ring.Records(32), ring.WithOverwrite())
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

		// Reopen at new larger capacity without WithOverwrite recovers new record.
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

		// Reopen with smaller capacity and WithOverwrite.
		dbSmaller, err := ring.Open[item](p, ring.Records(8), ring.WithOverwrite())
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

func TestScanAfter(t *testing.T) {
	t.Run("basic filtering and multi-chunk scan", func(t *testing.T) {
		const capacity = 120
		const total = 150
		db, err := ring.Open[item](path.Join(t.TempDir(), "after_basic.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= total; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}

		// WithAfter(0) imposes no lower bound and returns all retained records.
		var all []int64
		for rec, err := range db.Scan(ring.WithAfter(0)) {
			if err != nil {
				t.Fatalf("WithAfter(0): %s", err)
			}
			all = append(all, rec.ID)
		}
		if len(all) != capacity {
			t.Fatalf("WithAfter(0): want %d records; got %d", capacity, len(all))
		}
		for i, id := range all {
			want := int64(total - i)
			if id != want {
				t.Fatalf("WithAfter(0) idx %d: want %d; got %d", i, want, id)
			}
		}

		// WithAfter(70) spans > scanChunkSize (64): yields 150..71 (80 records).
		var got []int64
		for rec, err := range db.Scan(ring.WithAfter(70)) {
			if err != nil {
				t.Fatalf("WithAfter(70): %s", err)
			}
			got = append(got, rec.ID)
		}
		if len(got) != 80 {
			t.Fatalf("WithAfter(70): want 80 records; got %d", len(got))
		}
		for i, id := range got {
			want := int64(total - i)
			if id != want {
				t.Fatalf("WithAfter(70) idx %d: want %d; got %d", i, want, id)
			}
		}
	})

	t.Run("empty and boundary results", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "after_empty.db"), ring.Records(16))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for _, after := range []uint64{0, 1, math.MaxUint64} {
			for rec, err := range db.Scan(ring.WithAfter(after)) {
				t.Fatalf("empty db WithAfter(%d): expected empty; got rec=%+v err=%v", after, rec, err)
			}
		}

		if err := db.Append(item{ID: 1}); err != nil {
			t.Fatalf("append 1: %s", err)
		}
		for rec, err := range db.Scan(ring.WithAfter(1)) {
			t.Fatalf("single record WithAfter(1): expected empty; got rec=%+v err=%v", rec, err)
		}

		for i := int64(2); i <= 5; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		for _, after := range []uint64{5, 6, 100, math.MaxUint64} {
			for rec, err := range db.Scan(ring.WithAfter(after)) {
				t.Fatalf("head=5 WithAfter(%d): expected empty; got rec=%+v err=%v", after, rec, err)
			}
		}
	})

	t.Run("exact retention boundary", func(t *testing.T) {
		const capacity = 10
		db, err := ring.Open[item](path.Join(t.TempDir(), "after_retention.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 20; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		// Retained: 11..20 (currentOldest=11, headSeq=20).
		// WithAfter(10): seq 10 was evicted, but 11..20 are all retained -> no lap.
		var got []int64
		for rec, err := range db.Scan(ring.WithAfter(10)) {
			if err != nil {
				t.Fatalf("WithAfter(10): %s", err)
			}
			got = append(got, rec.ID)
		}
		want := []int64{20, 19, 18, 17, 16, 15, 14, 13, 12, 11}
		if len(got) != len(want) {
			t.Fatalf("WithAfter(10): want %v; got %v", want, got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("WithAfter(10): want %v; got %v", want, got)
			}
		}

		// WithAfter(9): seq 10 is missing -> ErrLapped immediately with 0 records.
		var count int
		var lapped bool
		for _, err := range db.Scan(ring.WithAfter(9)) {
			if errors.Is(err, ring.ErrLapped) {
				lapped = true
				continue
			}
			if err != nil {
				t.Fatalf("WithAfter(9): unexpected err: %s", err)
			}
			count++
		}
		if !lapped || count != 0 {
			t.Fatalf("WithAfter(9): want lapped=true count=0; got lapped=%v count=%d", lapped, count)
		}
	})

	t.Run("mid-scan appends without false lap", func(t *testing.T) {
		const capacity = 100
		db, err := ring.Open[item](path.Join(t.TempDir(), "after_mid_nolap.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= capacity; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}

		var got []int64
		for rec, err := range db.Scan(ring.WithAfter(20)) {
			if err != nil {
				t.Fatalf("scan: %s", err)
			}
			got = append(got, rec.ID)
			if len(got) == 1 {
				// Evict 1..20 so currentOldest becomes 21 (== minSeq); must not lap.
				for i := int64(capacity + 1); i <= capacity+20; i++ {
					if err := db.Append(item{ID: i}); err != nil {
						t.Fatalf("append inside scan: %s", err)
					}
				}
			}
		}
		if len(got) != 80 {
			t.Fatalf("want 80 records (100..21); got %d", len(got))
		}
		for i, id := range got {
			want := int64(100 - i)
			if id != want {
				t.Fatalf("idx %d: want %d; got %d", i, want, id)
			}
		}
	})

	t.Run("mid-scan appends causing lap", func(t *testing.T) {
		const capacity = 100
		db, err := ring.Open[item](path.Join(t.TempDir(), "after_mid_lap.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= capacity; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}

		var cur ring.Cursor
		var count int
		var lapped bool
		for _, err := range db.Scan(ring.WithAfter(20), ring.WithCursor(&cur)) {
			if err != nil {
				if errors.Is(err, ring.ErrLapped) {
					lapped = true
					break
				}
				t.Fatalf("unexpected err: %s", err)
			}
			count++
			if count == 1 {
				// Evict 1..21 so currentOldest becomes 22 (> minSeq=21).
				for i := int64(capacity + 1); i <= capacity+21; i++ {
					if err := db.Append(item{ID: i}); err != nil {
						t.Fatalf("append inside scan: %s", err)
					}
				}
			}
		}
		if !lapped {
			t.Fatalf("expected ErrLapped mid-scan")
		}
		if count != 64 {
			t.Fatalf("want 64 yielded records from chunk 1; got %d", count)
		}
		if cur.Seq != 37 {
			t.Fatalf("want cursor seq 37; got %d", cur.Seq)
		}
	})

	t.Run("early break during chunk 1 avoids lap", func(t *testing.T) {
		const capacity = 100
		db, err := ring.Open[item](path.Join(t.TempDir(), "after_early_break.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= capacity; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}

		var got []int64
		for rec, err := range db.Scan(ring.WithAfter(10)) {
			if err != nil {
				t.Fatalf("unexpected err: %s", err)
			}
			got = append(got, rec.ID)
			if len(got) == 1 {
				// Evict seq 11 (minSeq) while we only consume 5 records from chunk 1.
				for i := int64(capacity + 1); i <= capacity+15; i++ {
					if err := db.Append(item{ID: i}); err != nil {
						t.Fatalf("append inside scan: %s", err)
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
	})

	t.Run("interaction with WithLimit", func(t *testing.T) {
		const capacity = 10
		db, err := ring.Open[item](path.Join(t.TempDir(), "after_limit.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 20; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		// Retained: 11..20.

		// Limit <= 0 returns empty without error even if after is lapped.
		for _, lim := range []int{0, -1} {
			for rec, err := range db.Scan(ring.WithAfter(5), ring.WithLimit(lim)) {
				t.Fatalf("limit=%d WithAfter(5): expected empty; got rec=%+v err=%v", lim, rec, err)
			}
		}

		// WithAfter + WithLimit caps yielded records when not lapped.
		var got []int64
		for rec, err := range db.Scan(ring.WithAfter(12), ring.WithLimit(3)) {
			if err != nil {
				t.Fatalf("WithAfter(12) WithLimit(3): %s", err)
			}
			got = append(got, rec.ID)
		}
		want := []int64{20, 19, 18}
		if len(got) != len(want) {
			t.Fatalf("want %v; got %v", want, got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("want %v; got %v", want, got)
			}
		}

		// Already-lapped WithAfter + WithLimit immediately yields ErrLapped with 0 records.
		var count int
		var lapped bool
		for _, err := range db.Scan(ring.WithAfter(5), ring.WithLimit(5)) {
			if errors.Is(err, ring.ErrLapped) {
				lapped = true
				continue
			}
			if err != nil {
				t.Fatalf("unexpected err: %s", err)
			}
			count++
		}
		if !lapped || count != 0 {
			t.Fatalf("want lapped=true count=0; got lapped=%v count=%d", lapped, count)
		}
	})

	t.Run("interaction with WithCursor", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "after_cursor.db"), ring.Records(16))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 10; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}

		// Paginate records after seq 3 (i.e. 10..4) in pages of 3.
		var cur ring.Cursor
		var all []int64
		for range 4 {
			var page []int64
			for rec, err := range db.Scan(ring.WithAfter(3), ring.WithLimit(3), ring.WithCursor(&cur)) {
				if err != nil {
					t.Fatalf("scan page: %s", err)
				}
				page = append(page, rec.ID)
			}
			all = append(all, page...)
		}
		want := []int64{10, 9, 8, 7, 6, 5, 4}
		if len(all) != len(want) {
			t.Fatalf("want %v; got %v", want, all)
		}
		for i := range want {
			if all[i] != want[i] {
				t.Fatalf("want %v; got %v", want, all)
			}
		}
		if cur.Seq != 4 {
			t.Fatalf("want cursor seq 4; got %d", cur.Seq)
		}

		// Incremental polling pattern: capture newest seq on first yielded record.
		var lastSeq uint64
		var poll1 []int64
		var c1 ring.Cursor
		for rec, err := range db.Scan(ring.WithAfter(lastSeq), ring.WithCursor(&c1)) {
			if err != nil {
				t.Fatalf("poll 1: %s", err)
			}
			if len(poll1) == 0 {
				lastSeq = c1.Seq
			}
			poll1 = append(poll1, rec.ID)
		}
		if lastSeq != 10 || len(poll1) != 10 {
			t.Fatalf("poll 1: want lastSeq=10 len=10; got lastSeq=%d len=%d", lastSeq, len(poll1))
		}

		for i := int64(11); i <= 13; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		var poll2 []int64
		var c2 ring.Cursor
		for rec, err := range db.Scan(ring.WithAfter(lastSeq), ring.WithCursor(&c2)) {
			if err != nil {
				t.Fatalf("poll 2: %s", err)
			}
			if len(poll2) == 0 {
				lastSeq = c2.Seq
			}
			poll2 = append(poll2, rec.ID)
		}
		wantPoll2 := []int64{13, 12, 11}
		if len(poll2) != len(wantPoll2) || lastSeq != 13 {
			t.Fatalf("poll 2: want %v lastSeq=13; got %v lastSeq=%d", wantPoll2, poll2, lastSeq)
		}
		for i := range wantPoll2 {
			if poll2[i] != wantPoll2[i] {
				t.Fatalf("poll 2: want %v; got %v", wantPoll2, poll2)
			}
		}

		// Evicting after+1 between paginated pages yields ErrLapped immediately and preserves cursor.
		db2, err := ring.Open[item](path.Join(t.TempDir(), "after_cursor_lap.db"), ring.Records(8))
		if err != nil {
			t.Fatalf("open db2: %s", err)
		}
		defer db2.Close()

		for i := int64(1); i <= 10; i++ {
			if err := db2.Append(item{ID: i}); err != nil {
				t.Fatalf("append db2 %d: %s", i, err)
			}
		}
		// Retained: 3..10. Scan after=3 with limit=2 -> yields 10, 9; cur.Seq = 9.
		var cur2 ring.Cursor
		var p1 []int64
		for rec, err := range db2.Scan(ring.WithAfter(3), ring.WithLimit(2), ring.WithCursor(&cur2)) {
			if err != nil {
				t.Fatalf("db2 page 1: %s", err)
			}
			p1 = append(p1, rec.ID)
		}
		if len(p1) != 2 || p1[0] != 10 || p1[1] != 9 || cur2.Seq != 9 {
			t.Fatalf("db2 page 1: want [10 9] cur=9; got %v cur=%d", p1, cur2.Seq)
		}
		// Append 2 more (11, 12) -> retained becomes 5..12, evicting seq 4 (after+1).
		for i := int64(11); i <= 12; i++ {
			if err := db2.Append(item{ID: i}); err != nil {
				t.Fatalf("append db2 %d: %s", i, err)
			}
		}
		var lapped bool
		var p2Count int
		for _, err := range db2.Scan(ring.WithAfter(3), ring.WithLimit(2), ring.WithCursor(&cur2)) {
			if errors.Is(err, ring.ErrLapped) {
				lapped = true
				continue
			}
			if err != nil {
				t.Fatalf("db2 page 2 unexpected err: %s", err)
			}
			p2Count++
		}
		if !lapped || p2Count != 0 {
			t.Fatalf("db2 page 2: want lapped=true count=0; got lapped=%v count=%d", lapped, p2Count)
		}
		if cur2.Seq != 9 {
			t.Fatalf("db2 page 2: want cursor unchanged at 9; got %d", cur2.Seq)
		}
	})

	t.Run("closed db yields ErrClosed", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "after_closed.db"), ring.Records(16))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		if err := db.Append(item{ID: 1}); err != nil {
			t.Fatalf("append: %s", err)
		}
		if err := db.Close(); err != nil {
			t.Fatalf("close: %s", err)
		}
		var sawClosed bool
		for _, err := range db.Scan(ring.WithAfter(1)) {
			if errors.Is(err, ring.ErrClosed) {
				sawClosed = true
			} else {
				t.Fatalf("want ErrClosed; got %v", err)
			}
		}
		if !sawClosed {
			t.Fatalf("expected ErrClosed on Scan(WithAfter(1))")
		}
	})
}

func TestBounds(t *testing.T) {
	t.Run("empty, unwrapped, exact full, wrapped, and closed", func(t *testing.T) {
		p := path.Join(t.TempDir(), "bounds.db")
		db, err := ring.Open[item](p, ring.Records(5))
		if err != nil {
			t.Fatalf("open: %s", err)
		}

		if oldest, newest := db.Bounds(); oldest != 0 || newest != 0 {
			t.Fatalf("empty: want (0, 0); got (%d, %d)", oldest, newest)
		}

		if err := db.Append(item{ID: 1}); err != nil {
			t.Fatalf("append 1: %s", err)
		}
		if oldest, newest := db.Bounds(); oldest != 1 || newest != 1 {
			t.Fatalf("single: want (1, 1); got (%d, %d)", oldest, newest)
		}

		for i := int64(2); i <= 3; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		if oldest, newest := db.Bounds(); oldest != 1 || newest != 3 {
			t.Fatalf("partial: want (1, 3); got (%d, %d)", oldest, newest)
		}

		for i := int64(4); i <= 5; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		if oldest, newest := db.Bounds(); oldest != 1 || newest != 5 {
			t.Fatalf("exact full: want (1, 5); got (%d, %d)", oldest, newest)
		}

		for i := int64(6); i <= 12; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		if oldest, newest := db.Bounds(); oldest != 8 || newest != 12 {
			t.Fatalf("wrapped: want (8, 12); got (%d, %d)", oldest, newest)
		}

		if err := db.Close(); err != nil {
			t.Fatalf("close: %s", err)
		}
		if oldest, newest := db.Bounds(); oldest != 0 || newest != 0 {
			t.Fatalf("closed: want (0, 0); got (%d, %d)", oldest, newest)
		}

		// Reopen recovers identical Bounds().
		db2, err := ring.Open[item](p, ring.Records(5))
		if err != nil {
			t.Fatalf("reopen: %s", err)
		}
		defer db2.Close()
		if oldest, newest := db2.Bounds(); oldest != 8 || newest != 12 {
			t.Fatalf("reopen: want (8, 12); got (%d, %d)", oldest, newest)
		}
	})

	t.Run("capacity 1", func(t *testing.T) {
		db, err := ring.Open[item](path.Join(t.TempDir(), "bounds_cap1.db"), ring.Records(1))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		if oldest, newest := db.Bounds(); oldest != 0 || newest != 0 {
			t.Fatalf("empty: want (0, 0); got (%d, %d)", oldest, newest)
		}
		for i := uint64(1); i <= 4; i++ {
			if err := db.Append(item{ID: int64(i)}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
			if oldest, newest := db.Bounds(); oldest != i || newest != i {
				t.Fatalf("after %d appends: want (%d, %d); got (%d, %d)", i, i, i, oldest, newest)
			}
		}
	})

	t.Run("bytes capacity reflects retained range and count", func(t *testing.T) {
		// header is 8 bytes; record[item] is 16 bytes -> 175 bytes fits 10 records.
		db, err := ring.Open[item](path.Join(t.TempDir(), "bounds_bytes.db"), ring.Bytes(175))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		for i := int64(1); i <= 7; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		oldest, newest := db.Bounds()
		if oldest != 1 || newest != 7 || newest-oldest+1 != 7 {
			t.Fatalf("unwrapped: want (1, 7) count=7; got (%d, %d) count=%d", oldest, newest, newest-oldest+1)
		}

		for i := int64(8); i <= 25; i++ {
			if err := db.Append(item{ID: i}); err != nil {
				t.Fatalf("append %d: %s", i, err)
			}
		}
		oldest, newest = db.Bounds()
		if oldest != 16 || newest != 25 || newest-oldest+1 != 10 {
			t.Fatalf("wrapped: want (16, 25) count=10; got (%d, %d) count=%d", oldest, newest, newest-oldest+1)
		}
	})

	t.Run("concurrent append and bounds", func(t *testing.T) {
		const capacity = 64
		db, err := ring.Open[item](path.Join(t.TempDir(), "bounds_concurrent.db"), ring.Records(capacity))
		if err != nil {
			t.Fatalf("open: %s", err)
		}
		defer db.Close()

		const writers = 2
		const writesPerWriter = 500
		var wg sync.WaitGroup
		done := make(chan struct{})

		for range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := int64(1); i <= writesPerWriter; i++ {
					if err := db.Append(item{ID: i}); err != nil {
						t.Errorf("append: %s", err)
						return
					}
				}
			}()
		}

		var readerWG sync.WaitGroup
		for range 2 {
			readerWG.Add(1)
			go func() {
				defer readerWG.Done()
				var prevOldest, prevNewest uint64
				for {
					select {
					case <-done:
						return
					default:
					}
					oldest, newest := db.Bounds()
					if oldest == 0 && newest == 0 {
						continue
					}
					if oldest < 1 || oldest > newest {
						t.Errorf("invalid bounds: (%d, %d)", oldest, newest)
						return
					}
					if newest-oldest+1 > capacity {
						t.Errorf("retained count exceeds capacity: (%d, %d)", oldest, newest)
						return
					}
					if oldest < prevOldest || newest < prevNewest {
						t.Errorf("bounds regressed: prev=(%d, %d) cur=(%d, %d)", prevOldest, prevNewest, oldest, newest)
						return
					}
					prevOldest, prevNewest = oldest, newest
				}
			}()
		}

		wg.Wait()
		close(done)
		readerWG.Wait()

		oldest, newest := db.Bounds()
		wantTotal := uint64(writers * writesPerWriter)
		if oldest != wantTotal-capacity+1 || newest != wantTotal {
			t.Fatalf("final bounds: want (%d, %d); got (%d, %d)", wantTotal-capacity+1, wantTotal, oldest, newest)
		}
	})
}
