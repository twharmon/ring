package ring

import (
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
	ErrClosed = errors.New("ring: db closed")
	ErrLapped = errors.New("ring: reader lapped by writer")
	ErrLocked = errors.New("ring: db locked")
)

const scanChunkSize = 64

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
}

type Cursor struct {
	Seq uint64
}

type scanConfig struct {
	cursor *Cursor
	limit  int
	hasLim bool
	after  uint64
}

type scanOptionKind uint8

const (
	scanOptNone scanOptionKind = iota
	scanOptCursor
	scanOptLimit
	scanOptAfter
)

type scanOption struct {
	kind   scanOptionKind
	cursor *Cursor
	limit  int
	after  uint64
}

func WithCursor(c *Cursor) scanOption {
	return scanOption{kind: scanOptCursor, cursor: c}
}

func WithLimit(n int) scanOption {
	return scanOption{kind: scanOptLimit, limit: n}
}

// WithAfter restricts a scan to records appended with a sequence number
// strictly greater than seq. A value of 0 imposes no lower bound.
// If any record after seq has been overwritten before or during the scan,
// Scan yields ErrLapped.
func WithAfter(seq uint64) scanOption {
	return scanOption{kind: scanOptAfter, after: seq}
}

type openConfig struct {
	overwrite bool
}

type OpenOption func(*openConfig)

// WithOverwrite truncates and reinitializes an existing file if its header is
// invalid (wrong magic, truncated, or mismatched record type hash) or its size
// does not match the requested capacity.
func WithOverwrite() OpenOption {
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

type Capacity struct {
	kind capacityKind
	n    int64
}

func Records(n int64) Capacity {
	return Capacity{kind: capacityRecords, n: n}
}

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
	db.mu.Unlock()
	return nil
}

func (db *DB[T]) oldestSeqLocked(headSeq uint64) uint64 {
	if headSeq > uint64(db.recordCount) {
		return headSeq - uint64(db.recordCount) + 1
	}
	return 1
}

// Bounds returns the oldest and newest sequence numbers currently retained in
// the ring, or (0, 0) if the database is empty or closed.
func (db *DB[T]) Bounds() (oldest, newest uint64) {
	db.mu.Lock()
	if db.records == nil || db.seq <= 1 {
		db.mu.Unlock()
		return 0, 0
	}
	newest = db.seq - 1
	oldest = db.oldestSeqLocked(newest)
	db.mu.Unlock()
	return oldest, newest
}

// Scan iterates over records from newest to oldest.
func (db *DB[T]) Scan(opts ...scanOption) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		db.scan(opts, yield)
	}
}

func (db *DB[T]) scan(opts []scanOption, yield func(T, error) bool) {
	var cfg scanConfig
	for _, opt := range opts {
		switch opt.kind {
		case scanOptCursor:
			cfg.cursor = opt.cursor
		case scanOptLimit:
			cfg.limit = opt.limit
			cfg.hasLim = true
		case scanOptAfter:
			cfg.after = opt.after
		}
	}
	var zero T
	var buf [scanChunkSize]record[T]

	var (
		initialized bool
		nextSeq     uint64
		minSeq      uint64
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
		headSeq := db.seq - 1
		if headSeq == 0 {
			db.mu.Unlock()
			return
		}
		currentOldest := db.oldestSeqLocked(headSeq)

		if !initialized {
			initialized = true
			if cfg.hasLim && remaining <= 0 {
				db.mu.Unlock()
				return
			}
			if cfg.cursor != nil && cfg.cursor.Seq > 0 {
				if cfg.cursor.Seq == 1 {
					db.mu.Unlock()
					return
				}
				nextSeq = min(cfg.cursor.Seq-1, headSeq)
			} else {
				nextSeq = headSeq
			}
			if cfg.after > 0 {
				if nextSeq <= cfg.after {
					db.mu.Unlock()
					return
				}
				minSeq = cfg.after + 1
			} else {
				minSeq = currentOldest
			}
		}

		if nextSeq < currentOldest || (cfg.after > 0 && minSeq < currentOldest) {
			db.mu.Unlock()
			yield(zero, ErrLapped)
			return
		}

		floor := max(currentOldest, minSeq)
		avail := nextSeq - floor + 1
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

		nextSeq -= n
		if cfg.hasLim {
			remaining -= int(n)
			if remaining <= 0 {
				return
			}
		}
		if nextSeq < minSeq {
			return
		}
	}
}

func (db *DB[T]) closeLocked(remove bool) error {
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

func (db *DB[T]) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.closeLocked(false)
}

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
