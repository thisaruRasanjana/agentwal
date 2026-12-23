package eventlog

import (
	"errors"
	"fmt"
	"sync"
)

// SyncMode controls when appended records are fsynced to stable storage.
type SyncMode int

const (
	// SyncAlways fsyncs after every Append. This is the default.
	SyncAlways SyncMode = iota
	// SyncBatch defers fsync until the caller explicitly calls Sync.
	SyncBatch
	// SyncNone never fsyncs inside Append (explicit Sync still calls fsync).
	SyncNone
)

// Record is a single sequenced WAL entry.
type Record struct {
	Seq     uint64
	Payload []byte
}

// Log is the append-only, sequence-ordered write-ahead log interface.
type Log interface {
	Append(payload []byte) (uint64, error)
	Sync() error
	Read(fromSeq uint64) ([]Record, error)
	Close() error
}

// Options configures Open for a file-backed Log.
type Options struct {
	RunID         string
	SyncMode      SyncMode
	SegmentBytes  int64  // 0 uses DefaultSegmentBytes (64 MiB)
	MaxRecordSize uint32 // 0 uses DefaultMaxRecordSize (16 MiB)
	FS            FS     // nil uses the real OS filesystem
}

// Sentinel errors returned by eventlog.
var (
	ErrCorrupt          = errors.New("eventlog: corrupt log")
	ErrTornTail         = errors.New("eventlog: torn tail at end of log")
	ErrSeqDiscontinuity = errors.New("eventlog: sequence discontinuity")
	ErrRecordTooLarge   = errors.New("eventlog: record exceeds max size")
	ErrFatal            = errors.New("eventlog: fatal storage error")
	ErrClosed           = errors.New("eventlog: log is closed")
)

// MemoryLog is an in-memory implementation of Log for fast tests.
type MemoryLog struct {
	mu      sync.Mutex
	records []Record
	closed  bool
}

// NewMemoryLog returns an empty in-memory Log.
func NewMemoryLog() *MemoryLog {
	return &MemoryLog{}
}

func (m *MemoryLog) Append(payload []byte) (uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return 0, ErrClosed
	}
	if uint64(len(payload)) > uint64(DefaultMaxRecordSize) {
		return 0, fmt.Errorf("%w: %d > %d", ErrRecordTooLarge, len(payload), DefaultMaxRecordSize)
	}
	seq := uint64(len(m.records) + 1)
	cp := make([]byte, len(payload))
	copy(cp, payload)
	m.records = append(m.records, Record{Seq: seq, Payload: cp})
	return seq, nil
}

func (m *MemoryLog) Sync() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	return nil
}

func (m *MemoryLog) Read(fromSeq uint64) ([]Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrClosed
	}
	if fromSeq <= 1 {
		fromSeq = 1
	}
	startIdx := fromSeq - 1
	if startIdx >= uint64(len(m.records)) {
		return nil, nil
	}
	out := make([]Record, 0, uint64(len(m.records))-startIdx)
	for _, r := range m.records[startIdx:] {
		cp := make([]byte, len(r.Payload))
		copy(cp, r.Payload)
		out = append(out, Record{Seq: r.Seq, Payload: cp})
	}
	return out, nil
}

func (m *MemoryLog) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	return nil
}
