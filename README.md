<p align="center">
  <img src="logo.svg" alt="ring logo" width="128" height="128" />
</p>

<h1 align="center">ring</h1>

`ring` is an embedded, fixed-size persistent ring buffer database for Go (`github.com/twharmon/ring`). Once the configured capacity is reached, new records overwrite the oldest ones, keeping disk usage strictly bounded while surviving process restarts. Currently supports Linux (uses `fallocate`, `mmap`, and `flock`).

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

	for rec, err := range db.Scan(ring.WithLimit(10)) {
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
- Fixed-capacity strings: `ring.Str32`, `ring.Str64`, `ring.Str128`, `ring.Str256`

Use `ring.MakeStr32`, `ring.MakeStr64`, `ring.MakeStr128`, and `ring.MakeStr256` to construct string fields; inputs longer than the string's capacity (31, 63, 127, and 255 bytes respectively) are silently truncated. Each string type provides `.String()` and `.Equal(s)`.

Represent unsupported types with supported primitives — for example, store timestamps as `int64` Unix nanoseconds and booleans or enums as `uint8`.

### Capacity & Reopening

Specify capacity either by record count or by a byte budget:

```go
db, err := ring.Open[RequestLog]("requests.db", ring.Records(10_000))
// or fit as many records as possible within 16 MiB:
db, err := ring.Open[RequestLog]("requests.db", ring.Bytes(16 << 20))
```

Reopening an existing file requires the same struct layout and capacity. If either changed (or the file is invalid), `Open` returns an error unless you pass `ring.WithOverwrite()`, which truncates and reinitializes the file:

```go
db, err := ring.Open[RequestLog]("requests.db", ring.Records(10_000), ring.WithOverwrite())
```

Call `db.Close()` when finished, or `db.Destroy()` to close the database and delete its file from disk.

### Scanning & Pagination

`db.Scan` iterates over retained records from newest to oldest. Use `ring.WithLimit(n)` to cap the number of records yielded, and `ring.WithCursor(&cur)` to paginate backward across multiple `Scan` calls:

```go
var cur ring.Cursor

// First page of 25 newest records
for rec, err := range db.Scan(ring.WithLimit(25), ring.WithCursor(&cur)) {
	if err != nil {
		log.Fatal(err)
	}
	_ = rec
}

// Next older page; unaffected if new records are appended in between
for rec, err := range db.Scan(ring.WithLimit(25), ring.WithCursor(&cur)) {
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

### Reading New Records (`Bounds` + `WithAfter`)

To poll or resume from a checkpoint without re-reading older records, capture `newest` from `db.Bounds()` and pass `ring.WithAfter(lastSeq)` to `Scan`. Results are still yielded newest-to-oldest, stopping once sequence numbers reach `lastSeq`:

```go
_, lastSeq := db.Bounds()

// Later, after more appends:
for rec, err := range db.Scan(ring.WithAfter(lastSeq)) {
	if errors.Is(err, ring.ErrLapped) {
		// At least one record after lastSeq was overwritten before or during the scan
		break
	}
	if err != nil {
		log.Fatal(err)
	}
	_ = rec
}
_, lastSeq = db.Bounds()
```

### Concurrency & Errors

- **Single process, many goroutines:** `Append`, `Scan`, `Bounds`, `Close`, and `Destroy` are safe for concurrent use across goroutines within a single process.
- **Exclusive file lock:** `Open` takes a non-blocking exclusive lock (`flock`). Opening a database that is already open in the same or another process fails with `ring.ErrLocked`.
- **Sentinel errors:**
  - `ring.ErrLocked`: the database file is already open and locked.
  - `ring.ErrLapped`: the writer overwrote records past a `WithCursor` position or `WithAfter` bound.
  - `ring.ErrClosed`: `Append`, `Scan`, or `Destroy` was called on a closed database.
