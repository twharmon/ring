package ring

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"math"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"unsafe"
)

var (
	// ErrClosed is returned when an operation is attempted on a closed database.
	ErrClosed = errors.New("ring: db closed")
	// ErrLapped is returned by Scan or Tail when the writer overwrites records
	// past a reader's cursor.
	ErrLapped = errors.New("ring: reader lapped by writer")
	// ErrLocked is returned by Open when the database file is already locked by
	// another handle or process.
	ErrLocked = errors.New("ring: db locked")
)

const scanChunkSize = 64

// DB is an embedded, fixed-size persistent ring buffer database storing records
// of type T. Methods on DB are safe for concurrent use by multiple goroutines
// within a single process.
type DB[T any] struct {
	mu             sync.Mutex
	path           string
	recordCount    int64
	recordTypeHash uint32
	cursor         int64
	seq            uint64
	f              *os.File
	data           []byte
	records        []record[T]
	header         *header
	notify         chan struct{}
}

// Cursor tracks a reader's position across Scan and Tail calls. Its zero value
// starts from the default position for the operation.
type Cursor struct {
	// Seq is the sequence number of the last yielded record.
	Seq uint64
}

type readOptionKind uint8

const (
	readOptNone readOptionKind = iota
	readOptFrom
	readOptLimit
	readOptForward
	readOptLast
)

// ReadOption configures a Scan or Tail operation.
type ReadOption struct {
	kind   readOptionKind
	cursor *Cursor
	limit  int
	last   int
}

// From configures Scan or Tail to resume from c and update c with the sequence
// number of each yielded record.
func From(c *Cursor) ReadOption {
	return ReadOption{kind: readOptFrom, cursor: c}
}

// Limit caps the maximum number of records yielded by Scan or Tail.
func Limit(n int) ReadOption {
	return ReadOption{kind: readOptLimit, limit: n}
}

// Forward configures Scan to iterate from oldest to newest instead of newest to oldest.
func Forward() ReadOption {
	return ReadOption{kind: readOptForward}
}

// Last configures Tail to start by yielding up to the last n retained records
// before streaming future appends, unless a non-zero Cursor is provided via From.
func Last(n int) ReadOption {
	return ReadOption{kind: readOptLast, last: n}
}

type openConfig struct {
	overwrite bool
}

// OpenOption configures how Open initializes or opens a database file.
type OpenOption func(*openConfig)

// Overwrite truncates and reinitializes an existing file if its header is
// invalid (wrong magic, truncated, or mismatched record type hash) or its size
// does not match the requested capacity.
func Overwrite() OpenOption {
	return func(cfg *openConfig) {
		cfg.overwrite = true
	}
}

type capacityKind uint8

const (
	capacityNone capacityKind = iota
	capacityRecords
	capacityBytes
)

// Capacity specifies the fixed storage capacity of a database, constructed with
// Records or Bytes.
type Capacity struct {
	kind capacityKind
	n    int64
}

// Records returns a Capacity that holds exactly n records.
func Records(n int64) Capacity {
	return Capacity{kind: capacityRecords, n: n}
}

// Bytes returns a Capacity that fits as many records as possible within n bytes,
// including the file header.
func Bytes(n int64) Capacity {
	return Capacity{kind: capacityBytes, n: n}
}

func (c Capacity) resolve(recordSize int64) (int64, error) {
	headerSize := int64(unsafe.Sizeof(header{}))
	switch c.kind {
	case capacityRecords:
		if c.n <= 0 {
			return 0, fmt.Errorf("record capacity must be > 0")
		}
		if c.n > (int64(math.MaxInt)-headerSize)/recordSize {
			return 0, fmt.Errorf("capacity overflows max size")
		}
		return c.n, nil
	case capacityBytes:
		if c.n < headerSize+recordSize {
			return 0, fmt.Errorf("byte capacity must be at least %d bytes", headerSize+recordSize)
		}
		return (c.n - headerSize) / recordSize, nil
	default:
		return 0, fmt.Errorf("capacity must be specified using Records or Bytes")
	}
}

type header struct {
	magic [4]byte
	hash  uint32
}

type record[T any] struct {
	seq uint64
	val T
}

var magic = [4]byte{'R', 'I', 'N', 'G'}

// Open opens or creates a persistent ring buffer database at path with the
// given capacity. T must be a struct whose fields are all exported,
// non-anonymous, and of supported fixed-width types. Open acquires a
// non-blocking exclusive file lock and returns ErrLocked if the file is already
// open.
func Open[T any](path string, cap Capacity, opts ...OpenOption) (*DB[T], error) {
	var cfg openConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	recordSize, recordTypeHash, err := validate[T]()
	if err != nil {
		return nil, fmt.Errorf("validate: %w", err)
	}
	count, err := cap.resolve(recordSize)
	if err != nil {
		return nil, err
	}
	db := &DB[T]{
		path:           path,
		recordCount:    count,
		recordTypeHash: recordTypeHash,
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, fmt.Errorf("mkdir all: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open file: %w", err)
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, ErrLocked
		}
		return nil, fmt.Errorf("flock: %w", err)
	}
	db.f = f
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("stat: %w", err)
	}
	currentSize := fi.Size()
	fileSize := recordSize*count + int64(unsafe.Sizeof(header{}))
	shouldWriteHeader := currentSize == 0
	if !shouldWriteHeader {
		var hdr header
		hdrBytes := unsafe.Slice((*byte)(unsafe.Pointer(&hdr)), unsafe.Sizeof(hdr))
		_, err := f.ReadAt(hdrBytes, 0)
		var headerErr error
		if err != nil {
			if !errors.Is(err, io.EOF) {
				f.Close()
				return nil, fmt.Errorf("read header: %w", err)
			}
			headerErr = fmt.Errorf("read header: %w", err)
		} else if hdr.magic != magic {
			headerErr = fmt.Errorf("validate header: wrong magic")
		} else if hdr.hash != recordTypeHash {
			headerErr = fmt.Errorf("validate header: record type hash mismatch")
		} else if currentSize != fileSize {
			headerErr = fmt.Errorf("validate size: file size %d does not match capacity (%d bytes)", currentSize, fileSize)
		}
		if headerErr != nil {
			if !cfg.overwrite {
				f.Close()
				return nil, headerErr
			}
			if err := f.Truncate(0); err != nil {
				f.Close()
				return nil, fmt.Errorf("truncate: %w", err)
			}
			currentSize = 0
			shouldWriteHeader = true
		}
	}
	if currentSize < fileSize {
		if err := syscall.Fallocate(int(f.Fd()), 0, 0, fileSize); err != nil {
			f.Close()
			return nil, fmt.Errorf("fallocate: %w", err)
		}
	}
	data, err := syscall.Mmap(int(f.Fd()), 0, int(fileSize), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("mmap: %w", err)
	}
	db.data = data
	db.records = unsafe.Slice((*record[T])(unsafe.Pointer(&data[int64(unsafe.Sizeof(header{}))])), count)
	db.header = (*header)(unsafe.Pointer(&data[0]))
	if shouldWriteHeader {
		*db.header = header{
			magic: magic,
			hash:  recordTypeHash,
		}
	}
	if err := db.validateHeader(); err != nil {
		syscall.Munmap(data)
		f.Close()
		return nil, fmt.Errorf("validate header: %w", err)
	}
	db.recover()
	return db, nil
}

func (db *DB[T]) notifyLocked() {
	if db.notify != nil {
		close(db.notify)
		db.notify = nil
	}
}

// Append writes v to the database, overwriting the oldest record once capacity
// is reached. It returns ErrClosed if the database has been closed.
func (db *DB[T]) Append(v T) error {
	db.mu.Lock()
	if db.records == nil {
		db.mu.Unlock()
		return ErrClosed
	}
	if db.cursor == db.recordCount {
		db.cursor = 0
	}
	db.records[db.cursor] = record[T]{
		seq: db.seq,
		val: v,
	}
	db.seq++
	db.cursor++
	db.notifyLocked()
	db.mu.Unlock()
	return nil
}

func (db *DB[T]) oldestSeqLocked(headSeq uint64) uint64 {
	if headSeq > uint64(db.recordCount) {
		return headSeq - uint64(db.recordCount) + 1
	}
	return 1
}

type scanConfig struct {
	cursor  *Cursor
	limit   int
	hasLim  bool
	forward bool
}

// Scan iterates over retained records from newest to oldest, or from oldest to
// newest when Forward() is provided.
func (db *DB[T]) Scan(opts ...ReadOption) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		db.scan(opts, yield)
	}
}

func (db *DB[T]) scan(opts []ReadOption, yield func(T, error) bool) {
	var cfg scanConfig
	for _, opt := range opts {
		switch opt.kind {
		case readOptFrom:
			cfg.cursor = opt.cursor
		case readOptLimit:
			cfg.limit = opt.limit
			cfg.hasLim = true
		case readOptForward:
			cfg.forward = true
		}
	}
	if cfg.forward {
		db.scanForward(cfg, yield)
	} else {
		db.scanBackward(cfg, yield)
	}
}

func (db *DB[T]) scanBackward(cfg scanConfig, yield func(T, error) bool) {
	var zero T
	var buf [scanChunkSize]record[T]

	var (
		initialized bool
		nextSeq     uint64
		remaining   int
	)
	if cfg.hasLim {
		remaining = cfg.limit
	}

	for {
		db.mu.Lock()
		if db.records == nil {
			db.mu.Unlock()
			yield(zero, ErrClosed)
			return
		}
		if cfg.hasLim && remaining <= 0 {
			db.mu.Unlock()
			return
		}
		headSeq := db.seq - 1
		if headSeq == 0 {
			db.mu.Unlock()
			return
		}
		currentOldest := db.oldestSeqLocked(headSeq)

		if !initialized {
			initialized = true
			if cfg.cursor != nil && cfg.cursor.Seq > 0 {
				if cfg.cursor.Seq == 1 {
					db.mu.Unlock()
					return
				}
				nextSeq = min(cfg.cursor.Seq-1, headSeq)
			} else {
				nextSeq = headSeq
			}
		}

		if nextSeq < currentOldest {
			db.mu.Unlock()
			yield(zero, ErrLapped)
			return
		}

		avail := nextSeq - currentOldest + 1
		n := min(uint64(scanChunkSize), avail)
		if cfg.hasLim && uint64(remaining) < n {
			n = uint64(remaining)
		}

		delta := headSeq - nextSeq
		idx := (db.cursor - 1) - int64(delta)
		if idx < 0 {
			idx += db.recordCount
		}
		for i := range int(n) {
			buf[i] = db.records[idx]
			idx--
			if idx < 0 {
				idx = db.recordCount - 1
			}
		}
		db.mu.Unlock()

		for i := range int(n) {
			if cfg.cursor != nil {
				cfg.cursor.Seq = buf[i].seq
			}
			if !yield(buf[i].val, nil) {
				return
			}
		}

		if cfg.hasLim {
			remaining -= int(n)
			if remaining <= 0 {
				return
			}
		}
		if n == avail {
			return
		}
		nextSeq -= n
	}
}

func (db *DB[T]) scanForward(cfg scanConfig, yield func(T, error) bool) {
	var zero T
	var buf [scanChunkSize]record[T]

	var (
		initialized bool
		nextSeq     uint64
		maxSeq      uint64
		remaining   int
	)
	if cfg.hasLim {
		remaining = cfg.limit
	}

	for {
		db.mu.Lock()
		if db.records == nil {
			db.mu.Unlock()
			yield(zero, ErrClosed)
			return
		}
		if cfg.hasLim && remaining <= 0 {
			db.mu.Unlock()
			return
		}
		headSeq := db.seq - 1
		if headSeq == 0 {
			db.mu.Unlock()
			return
		}
		currentOldest := db.oldestSeqLocked(headSeq)

		if !initialized {
			initialized = true
			maxSeq = headSeq
			if cfg.cursor != nil && cfg.cursor.Seq > 0 {
				if cfg.cursor.Seq >= maxSeq {
					db.mu.Unlock()
					return
				}
				nextSeq = cfg.cursor.Seq + 1
			} else {
				nextSeq = currentOldest
			}
		}

		if nextSeq < currentOldest {
			db.mu.Unlock()
			yield(zero, ErrLapped)
			return
		}

		avail := maxSeq - nextSeq + 1
		n := min(uint64(scanChunkSize), avail)
		if cfg.hasLim && uint64(remaining) < n {
			n = uint64(remaining)
		}

		delta := headSeq - nextSeq
		idx := (db.cursor - 1) - int64(delta)
		if idx < 0 {
			idx += db.recordCount
		}
		for i := range int(n) {
			buf[i] = db.records[idx]
			idx++
			if idx == db.recordCount {
				idx = 0
			}
		}
		db.mu.Unlock()

		for i := range int(n) {
			if cfg.cursor != nil {
				cfg.cursor.Seq = buf[i].seq
			}
			if !yield(buf[i].val, nil) {
				return
			}
		}

		if cfg.hasLim {
			remaining -= int(n)
			if remaining <= 0 {
				return
			}
		}
		if n == avail {
			return
		}
		nextSeq += n
	}
}

type tailConfig struct {
	cursor *Cursor
	limit  int
	hasLim bool
	last   int
}

// Tail iterates over records from oldest to newest, blocking for new appends
// until ctx is canceled, the limit is reached, or an error occurs.
func (db *DB[T]) Tail(ctx context.Context, opts ...ReadOption) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		db.tail(ctx, opts, yield)
	}
}

func (db *DB[T]) tail(ctx context.Context, opts []ReadOption, yield func(T, error) bool) {
	var cfg tailConfig
	for _, opt := range opts {
		switch opt.kind {
		case readOptFrom:
			cfg.cursor = opt.cursor
		case readOptLimit:
			cfg.limit = opt.limit
			cfg.hasLim = true
		case readOptLast:
			cfg.last = opt.last
		}
	}
	var zero T
	var buf [scanChunkSize]record[T]

	var (
		initialized bool
		waitForever bool
		nextSeq     uint64
		remaining   int
	)
	if cfg.hasLim {
		remaining = cfg.limit
	}

	for {
		if ctx.Err() != nil {
			return
		}

		db.mu.Lock()
		if db.records == nil {
			db.mu.Unlock()
			yield(zero, ErrClosed)
			return
		}
		if cfg.hasLim && remaining <= 0 {
			db.mu.Unlock()
			return
		}

		headSeq := db.seq - 1
		if !initialized {
			initialized = true
			if cfg.cursor != nil && cfg.cursor.Seq > 0 {
				if cfg.cursor.Seq == math.MaxUint64 {
					waitForever = true
				} else {
					nextSeq = cfg.cursor.Seq + 1
				}
			} else if cfg.last > 0 {
				if headSeq == 0 {
					nextSeq = 1
				} else {
					currentOldest := db.oldestSeqLocked(headSeq)
					retained := headSeq - currentOldest + 1
					if uint64(cfg.last) >= retained {
						nextSeq = currentOldest
					} else {
						nextSeq = headSeq - uint64(cfg.last) + 1
					}
				}
			} else {
				nextSeq = headSeq + 1
			}
		}

		if waitForever || headSeq == 0 || nextSeq > headSeq {
			if db.notify == nil {
				db.notify = make(chan struct{})
			}
			ch := db.notify
			db.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return
			}
		}

		currentOldest := db.oldestSeqLocked(headSeq)
		if nextSeq < currentOldest {
			db.mu.Unlock()
			yield(zero, ErrLapped)
			return
		}

		avail := headSeq - nextSeq + 1
		n := min(uint64(scanChunkSize), avail)
		if cfg.hasLim && uint64(remaining) < n {
			n = uint64(remaining)
		}

		delta := headSeq - nextSeq
		idx := (db.cursor - 1) - int64(delta)
		if idx < 0 {
			idx += db.recordCount
		}
		for i := range int(n) {
			buf[i] = db.records[idx]
			idx++
			if idx == db.recordCount {
				idx = 0
			}
		}
		db.mu.Unlock()

		for i := range int(n) {
			if cfg.cursor != nil {
				cfg.cursor.Seq = buf[i].seq
			}
			if !yield(buf[i].val, nil) {
				return
			}
		}

		if cfg.hasLim {
			remaining -= int(n)
			if remaining <= 0 {
				return
			}
		}
		if nextSeq > math.MaxUint64-n {
			waitForever = true
		} else {
			nextSeq += n
		}
	}
}

func (db *DB[T]) closeLocked(remove bool) error {
	db.notifyLocked()
	var munmapErr, removeErr, closeErr error
	if db.data != nil {
		munmapErr = syscall.Munmap(db.data)
		db.data = nil
		db.records = nil
		db.header = nil
	}
	if remove {
		removeErr = os.Remove(db.path)
	}
	if db.f != nil {
		closeErr = db.f.Close()
		db.f = nil
	}
	return errors.Join(munmapErr, removeErr, closeErr)
}

// Close unmaps the database file, releases its file lock, and closes it.
// Pending Tail calls wake up and terminate with ErrClosed.
func (db *DB[T]) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.closeLocked(false)
}

// Destroy closes the database and removes its underlying file from disk.
// It returns ErrClosed if the database has already been closed.
func (db *DB[T]) Destroy() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.f == nil {
		return ErrClosed
	}
	return db.closeLocked(true)
}

func (db *DB[T]) validateHeader() error {
	if db.header.magic != magic {
		return fmt.Errorf("wrong magic")
	}
	if db.header.hash != db.recordTypeHash {
		return fmt.Errorf("record type hash mismatch")
	}
	return nil
}

func (db *DB[T]) recover() {
	first := db.records[0].seq
	if first == 0 {
		db.seq = 1
		db.cursor = 0
		return
	}
	lo, hi := int64(1), db.recordCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		if db.records[mid].seq > first {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	db.cursor = lo
	db.seq = db.records[lo-1].seq + 1
}
