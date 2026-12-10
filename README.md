<p align="center">
  <img src="logo.svg" alt="ring logo" width="128" height="128" />
</p>

<h1 align="center">ring</h1>

`ring` is a high-throughput, embedded, fixed-size persistent ring buffer database for Go (`github.com/twharmon/ring`). Once the configured capacity is reached, new records overwrite the oldest ones, keeping disk usage strictly bounded while surviving process restarts. Reads and writes operate directly on an `mmap`’d ring with zero heap allocations ([benchmarks](#benchmarks)). Currently supports Linux (uses `fallocate`, `mmap`, and `flock`).

## Install

```sh
go get github.com/twharmon/ring
```

## Quick Start

```go
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/twharmon/ring"
)

type RequestLog struct {
	Timestamp int64
	Host      ring.Str64
	Latency   time.Duration
	Status    uint16
}

func main() {
	db, err := ring.Open[RequestLog]("requests.db", ring.Records(100_000))
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close()

	if err := db.Append(RequestLog{
		Timestamp: time.Now().UnixNano(),
		Host:      ring.MakeStr64("api.example.com"),
		Latency:   12 * time.Millisecond,
		Status:    200,
	}); err != nil {
		log.Fatal(err)
	}

	for rec, err := range db.Scan(ring.Limit(10)) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s %d (%s)\n", rec.Host.String(), rec.Status, rec.Latency)
	}
}
```

## Usage

### Record Types

`T` in `ring.Open[T]` must be a Go struct whose fields are all exported and non-anonymous. Supported field types are:

- Fixed-width integers: `int8`, `int16`, `int32`, `int64`, `uint8`, `uint16`, `uint32`, `uint64`
- Floats: `float32`, `float64`
- Durations: `time.Duration`
- Fixed-capacity strings: `ring.Str32`, `ring.Str64`, `ring.Str128`, `ring.Str256`, `ring.Str512`, `ring.Str1024`

Use `ring.MakeStr32`, `ring.MakeStr64`, `ring.MakeStr128`, `ring.MakeStr256`, `ring.MakeStr512`, and `ring.MakeStr1024` to construct string fields; inputs longer than the string's capacity (31, 63, 127, 255, 510, and 1022 bytes respectively) are silently truncated. Each string type provides `.String()` and `.Equal(s)`.

Represent unsupported types with supported primitives — for example, store timestamps as `int64` Unix nanoseconds and booleans or enums as `uint8`.

### Capacity & Reopening

Specify capacity either by record count or by a byte budget:

```go
db, err := ring.Open[RequestLog]("requests.db", ring.Records(10_000))
// or fit as many records as possible within 16 MiB:
db, err := ring.Open[RequestLog]("requests.db", ring.Bytes(16 << 20))
```

Reopening an existing file requires the same struct layout and capacity. If either changed (or the file is invalid), `Open` returns an error unless you pass `ring.Overwrite()`, which truncates and reinitializes the file:

```go
db, err := ring.Open[RequestLog]("requests.db", ring.Records(10_000), ring.Overwrite())
```

Call `db.Close()` when finished, or `db.Destroy()` to close the database and delete its file from disk.

### Scanning & Pagination

`db.Scan` iterates over retained records from newest to oldest by default (pass `ring.Forward()` to iterate oldest to newest). Use `ring.Limit(n)` to cap the number of records yielded, and `ring.From(&cur)` to paginate across multiple `Scan` calls:

```go
var cur ring.Cursor

// First page of 25 newest records
for rec, err := range db.Scan(ring.Limit(25), ring.From(&cur)) {
	if err != nil {
		log.Fatal(err)
	}
	_ = rec
}

// Next older page; unaffected if new records are appended in between
for rec, err := range db.Scan(ring.Limit(25), ring.From(&cur)) {
	if errors.Is(err, ring.ErrLapped) {
		// Older records were overwritten past the cursor before this page could be read
		break
	}
	if err != nil {
		log.Fatal(err)
	}
	_ = rec
}
```

### Live Tailing (`Tail`)

`db.Tail(ctx, ...)` streams records from oldest to newest, blocking for new appends until `ctx` is canceled, `ring.Limit(n)` is reached, or an error occurs. By default it starts from future appends; pass `ring.Last(n)` to replay the last `n` retained records first with no gap before live writes, and `ring.From(&cur)` to track or resume from a checkpoint:

```go
var cur ring.Cursor

// Start by replaying up to the last 10 records (or resume from cur if non-zero),
// then continue streaming new appends until ctx is canceled.
for rec, err := range db.Tail(ctx, ring.Last(10), ring.From(&cur)) {
	if errors.Is(err, ring.ErrLapped) {
		// Records after cur.Seq were overwritten before they could be read;
		// reset cur = ring.Cursor{} to resume from Last(10) (or live head without Last).
		cur = ring.Cursor{}
		break
	}
	if err != nil {
		log.Fatal(err)
	}
	_ = rec
}
```

### Concurrency & Errors

- **Single process, many goroutines:** `Append`, `Scan`, `Tail`, `Close`, and `Destroy` are safe for concurrent use across goroutines within a single process.
- **Exclusive file lock:** `Open` takes a non-blocking exclusive lock (`flock`). Opening a database that is already open in the same or another process fails with `ring.ErrLocked`.
- **Sentinel errors:**
  - `ring.ErrLocked`: the database file is already open and locked.
  - `ring.ErrLapped`: the writer overwrote records past a `From` cursor position.
  - `ring.ErrClosed`: `Append`, `Scan`, `Tail`, or `Destroy` was called on a closed database.

## Benchmarks

Because `ring` pre-allocates the file and copies fixed-width structs directly into an `mmap`’d region with no serialization or per-append `fsync`, hot-path reads and writes run at memory speed with zero heap allocations (`0 B/op`, `0 allocs/op`).

Sample results on Linux (`AMD Ryzen 7 7840HS`, 16-byte record / 24-byte on-disk slot, 1M-record warm ring):

| Benchmark | Latency | Throughput | Allocs |
| :--- | ---: | ---: | ---: |
| `Append` (1 writer) | ~4.0 ns/op | ~250M appends/s | 0 |
| `Append` (2 writers) | ~9.7 ns/op | ~103M appends/s | 0 |
| `Append` (8 writers) | ~24.3 ns/op | ~41M appends/s | 0 |
| `Append` (64 writers) | ~46.0 ns/op | ~22M appends/s | 0 |
| `Scan(Limit(100))` | ~334 ns/op | ~300M records/s | 0 |

Reproduce locally with:

```sh
go test -bench=. -benchmem ./...
```

- **Persistence model:** `Append` writes directly to `MAP_SHARED` memory without calling `msync`/`fsync` per write. Appends survive process crashes, while power-loss durability depends on kernel dirty-page writeback.
- **Scaling factors:** Throughput depends on record size (larger structs become memory-bandwidth bound), mutex contention across concurrent writers, and underlying storage bandwidth if sustained writes or ring size exceed available page cache.
- **Fast recovery:** Reopening an existing database locates the write head via `O(log N)` binary search rather than scanning the file.
