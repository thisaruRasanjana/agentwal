package eventlog

import (
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/thisaruRasanjana/agentwal/internal/failpoint"
)

// FileLog is a durable, append-only, segmented WAL backed by an FS.
type FileLog struct {
	mu               sync.Mutex
	dir              string
	runID            string
	syncMode         SyncMode
	segmentBytes     int64
	maxRecordSize    uint32
	fs               FS
	active           File
	activeNum        uint64
	activeSize       int64
	activeHeaderSize int64
	nextSeq          uint64
	fatalErr         error
	closed           bool
}

// Open opens or creates a file-backed WAL in dir, verifying all segments and
// repairing only a torn tail (or incomplete trailing segment header) on the last segment.
func Open(dir string, opts Options) (*FileLog, error) {
	fs := opts.FS
	if fs == nil {
		fs = osFS{}
	}
	segBytes := opts.SegmentBytes
	if segBytes <= 0 {
		segBytes = DefaultSegmentBytes
	}
	maxRec := opts.MaxRecordSize
	if maxRec == 0 {
		maxRec = DefaultMaxRecordSize
	}

	if err := fs.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	segs, err := listSegments(fs, dir)
	if err != nil {
		return nil, err
	}

	l := &FileLog{
		dir:           dir,
		runID:         opts.RunID,
		syncMode:      opts.SyncMode,
		segmentBytes:  segBytes,
		maxRecordSize: maxRec,
		fs:            fs,
		nextSeq:       1,
	}

	if len(segs) == 0 {
		if err := l.createSegment(1, 1); err != nil {
			return nil, err
		}
		return l, nil
	}

	expectedRunID := opts.RunID
	expectedNextSeq := uint64(1)
	var validSegs []segmentFile
	var lastValidOffset int64
	var lastHeaderSize int64

	for i, seg := range segs {
		isLast := i == len(segs)-1
		f, err := fs.OpenFile(seg.Path, os.O_RDWR, 0o644)
		if err != nil {
			return nil, err
		}
		fi, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		fileSize := fi.Size()

		hdr, incomplete, err := decodeSegmentHeader(f, fileSize, expectedRunID)
		if err != nil {
			closeErr := f.Close()
			return nil, errors.Join(err, closeErr)
		}
		if incomplete {
			closeErr := f.Close()
			if closeErr != nil {
				return nil, closeErr
			}
			if !isLast {
				return nil, fmt.Errorf("%w: incomplete header in non-last segment %s", ErrCorrupt, seg.Name)
			}
			// Delete trailing incomplete segment with no valid records and fsync parent dir.
			if err := fs.Remove(seg.Path); err != nil {
				return nil, err
			}
			if err := fs.SyncDir(dir); err != nil {
				return nil, fmt.Errorf("%w: sync dir after removing incomplete segment: %v", ErrFatal, err)
			}
			continue
		}

		if expectedRunID == "" {
			expectedRunID = hdr.RunID
			l.runID = hdr.RunID
		}
		if hdr.FirstSeq != expectedNextSeq {
			closeErr := f.Close()
			return nil, errors.Join(
				fmt.Errorf("%w: segment %s starts at seq %d, expected %d", ErrSeqDiscontinuity, seg.Name, hdr.FirstSeq, expectedNextSeq),
				closeErr,
			)
		}

		validOff, count, torn, err := scanSegmentRecords(f, hdr.Size, fileSize, maxRec, isLast)
		if err != nil {
			closeErr := f.Close()
			return nil, errors.Join(fmt.Errorf("%s: %w", seg.Name, err), closeErr)
		}
		if torn {
			if err := f.Truncate(validOff); err != nil {
				closeErr := f.Close()
				return nil, errors.Join(err, closeErr)
			}
			if err := f.Sync(); err != nil {
				closeErr := f.Close()
				return nil, errors.Join(fmt.Errorf("%w: sync after tail repair: %v", ErrFatal, err), closeErr)
			}
		}
		if err := f.Close(); err != nil {
			return nil, err
		}

		expectedNextSeq = hdr.FirstSeq + count
		validSegs = append(validSegs, seg)
		lastValidOffset = validOff
		lastHeaderSize = hdr.Size
	}

	l.nextSeq = expectedNextSeq

	if len(validSegs) == 0 {
		// All segments were removed (only segment-000001.wal had an incomplete header).
		if err := l.createSegment(1, 1); err != nil {
			return nil, err
		}
		return l, nil
	}

	lastSeg := validSegs[len(validSegs)-1]
	f, err := fs.OpenFile(lastSeg.Path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err := f.Seek(lastValidOffset, io.SeekStart); err != nil {
		closeErr := f.Close()
		return nil, errors.Join(err, closeErr)
	}
	l.active = f
	l.activeNum = lastSeg.Number
	l.activeSize = lastValidOffset
	l.activeHeaderSize = lastHeaderSize
	return l, nil
}

func scanSegmentRecords(f File, startOff, fileSize int64, maxRec uint32, isLast bool) (validOff int64, count uint64, torn bool, err error) {
	off := startOff
	var hdrBuf [recordHeaderSize]byte

	for off < fileSize {
		rem := fileSize - off
		if rem < recordHeaderSize {
			if isLast {
				return off, count, true, nil
			}
			return off, count, false, fmt.Errorf("%w: short record header at offset %d", ErrCorrupt, off)
		}

		if _, err := f.ReadAt(hdrBuf[:], off); err != nil {
			return off, count, false, err
		}
		length := binaryUint32LE(hdrBuf[0:4])
		wantCRC := binaryUint32LE(hdrBuf[4:8])

		if length > maxRec {
			return off, count, false, fmt.Errorf("%w: record length %d exceeds cap %d at offset %d", ErrCorrupt, length, maxRec, off)
		}

		frameSize := int64(recordHeaderSize) + int64(length)
		if rem < frameSize {
			if isLast {
				return off, count, true, nil
			}
			return off, count, false, fmt.Errorf("%w: short record payload at offset %d", ErrCorrupt, off)
		}

		var payload []byte
		if length > 0 {
			payload = make([]byte, length)
			if _, err := f.ReadAt(payload, off+recordHeaderSize); err != nil {
				return off, count, false, err
			}
		}
		gotCRC := crc32.Checksum(payload, castagnoliTable)
		if gotCRC != wantCRC {
			if isLast && off+frameSize == fileSize {
				return off, count, true, nil
			}
			return off, count, false, fmt.Errorf("%w: record CRC mismatch at offset %d (got 0x%08x, want 0x%08x)", ErrCorrupt, off, gotCRC, wantCRC)
		}

		off += frameSize
		count++
	}

	return off, count, false, nil
}

func (l *FileLog) createSegment(num uint64, firstSeq uint64) error {
	if len(l.runID) > maxRunIDLen {
		return fmt.Errorf("%w: run_id length %d exceeds cap %d", ErrRecordTooLarge, len(l.runID), maxRunIDLen)
	}
	name := segmentFilename(num)
	path := filepath.Join(l.dir, name)
	f, err := l.fs.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	hdr := encodeSegmentHeader(l.runID, firstSeq)
	if num > 1 {
		failpoint.HitFunc("after_segment_rotate_before_header_sync", func() {
			_ = writeAll(f, hdr[:len(hdr)/2])
		})
	}
	if err := writeAll(f, hdr); err != nil {
		closeErr := f.Close()
		l.fatalErr = fmt.Errorf("%w: write segment header: %v", ErrFatal, errors.Join(err, closeErr))
		return l.fatalErr
	}
	if err := f.Sync(); err != nil {
		closeErr := f.Close()
		l.fatalErr = fmt.Errorf("%w: sync new segment: %v", ErrFatal, errors.Join(err, closeErr))
		return l.fatalErr
	}
	if err := l.fs.SyncDir(l.dir); err != nil {
		closeErr := f.Close()
		l.fatalErr = fmt.Errorf("%w: sync dir after creating segment: %v", ErrFatal, errors.Join(err, closeErr))
		return l.fatalErr
	}
	l.active = f
	l.activeNum = num
	l.activeSize = int64(len(hdr))
	l.activeHeaderSize = int64(len(hdr))
	return nil
}

func (l *FileLog) rotateLocked() error {
	if l.active != nil {
		if err := l.active.Sync(); err != nil {
			l.fatalErr = fmt.Errorf("%w: sync segment before rotation: %v", ErrFatal, err)
			_ = l.active.Close()
			l.active = nil
			return l.fatalErr
		}
		if err := l.active.Close(); err != nil {
			l.fatalErr = fmt.Errorf("%w: close segment before rotation: %v", ErrFatal, err)
			l.active = nil
			return l.fatalErr
		}
		l.active = nil
	}
	return l.createSegment(l.activeNum+1, l.nextSeq)
}

func (l *FileLog) Append(payload []byte) (uint64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.fatalErr != nil {
		return 0, l.fatalErr
	}
	if l.closed {
		return 0, ErrClosed
	}
	if uint64(len(payload)) > uint64(l.maxRecordSize) {
		return 0, fmt.Errorf("%w: %d > %d", ErrRecordTooLarge, len(payload), l.maxRecordSize)
	}

	frame := encodeRecord(payload)
	if l.activeSize > l.activeHeaderSize && l.activeSize+int64(len(frame)) > l.segmentBytes {
		if err := l.rotateLocked(); err != nil {
			return 0, err
		}
	}

	failpoint.HitFunc("mid_record_write", func() {
		_ = writeAll(l.active, frame[:len(frame)/2])
	})
	if err := writeAll(l.active, frame); err != nil {
		// A partial write leaves a damaged tail; poison the handle so recovery
		// reopens and truncates cleanly instead of appending after garbage.
		l.fatalErr = fmt.Errorf("%w: write record: %v", ErrFatal, err)
		return 0, l.fatalErr
	}

	seq := l.nextSeq
	l.nextSeq++
	l.activeSize += int64(len(frame))

	switch failpoint.PendingEvent() {
	case "intent":
		failpoint.Hit("before_intent_sync")
	case "result":
		failpoint.Hit("after_result_append_before_sync")
	case "resolve":
		failpoint.Hit("after_resolve_append_before_sync")
	}

	if l.syncMode == SyncAlways {
		if err := l.syncLocked(); err != nil {
			return 0, err
		}
	}

	return seq, nil
}

func (l *FileLog) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.fatalErr != nil {
		return l.fatalErr
	}
	if l.closed {
		return ErrClosed
	}
	return l.syncLocked()
}

func (l *FileLog) syncLocked() error {
	if l.active == nil {
		return nil
	}
	if err := l.active.Sync(); err != nil {
		l.fatalErr = fmt.Errorf("%w: fsync failed: %v", ErrFatal, err)
		return l.fatalErr
	}
	return nil
}

func (l *FileLog) Read(fromSeq uint64) ([]Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil, ErrClosed
	}
	if fromSeq <= 1 {
		fromSeq = 1
	}

	segs, err := listSegments(l.fs, l.dir)
	if err != nil {
		return nil, err
	}

	expectedRunID := l.runID
	expectedNextSeq := uint64(1)
	var out []Record

	for _, seg := range segs {
		f, err := l.fs.OpenFile(seg.Path, os.O_RDONLY, 0o644)
		if err != nil {
			return nil, err
		}
		fi, err := f.Stat()
		if err != nil {
			closeErr := f.Close()
			return nil, errors.Join(err, closeErr)
		}
		fileSize := fi.Size()

		hdr, incomplete, err := decodeSegmentHeader(f, fileSize, expectedRunID)
		if err != nil {
			closeErr := f.Close()
			return nil, errors.Join(err, closeErr)
		}
		if incomplete {
			closeErr := f.Close()
			return nil, errors.Join(fmt.Errorf("%w: incomplete header in %s", ErrCorrupt, seg.Name), closeErr)
		}
		if expectedRunID == "" {
			expectedRunID = hdr.RunID
		}
		if hdr.FirstSeq != expectedNextSeq {
			closeErr := f.Close()
			return nil, errors.Join(
				fmt.Errorf("%w: segment %s starts at seq %d, expected %d", ErrSeqDiscontinuity, seg.Name, hdr.FirstSeq, expectedNextSeq),
				closeErr,
			)
		}

		off := hdr.Size
		seq := hdr.FirstSeq
		var hdrBuf [recordHeaderSize]byte
		for off < fileSize {
			rem := fileSize - off
			if rem < recordHeaderSize {
				closeErr := f.Close()
				return nil, errors.Join(fmt.Errorf("%w: short record header in %s at offset %d", ErrCorrupt, seg.Name, off), closeErr)
			}
			if _, err := f.ReadAt(hdrBuf[:], off); err != nil {
				closeErr := f.Close()
				return nil, errors.Join(err, closeErr)
			}
			length := binaryUint32LE(hdrBuf[0:4])
			wantCRC := binaryUint32LE(hdrBuf[4:8])
			if length > l.maxRecordSize {
				closeErr := f.Close()
				return nil, errors.Join(fmt.Errorf("%w: record length %d exceeds cap %d", ErrCorrupt, length, l.maxRecordSize), closeErr)
			}
			frameSize := int64(recordHeaderSize) + int64(length)
			if rem < frameSize {
				closeErr := f.Close()
				return nil, errors.Join(fmt.Errorf("%w: short record payload in %s at offset %d", ErrCorrupt, seg.Name, off), closeErr)
			}
			payload := make([]byte, length)
			if length > 0 {
				if _, err := f.ReadAt(payload, off+recordHeaderSize); err != nil {
					closeErr := f.Close()
					return nil, errors.Join(err, closeErr)
				}
			}
			if gotCRC := crc32.Checksum(payload, castagnoliTable); gotCRC != wantCRC {
				closeErr := f.Close()
				return nil, errors.Join(fmt.Errorf("%w: record CRC mismatch in %s at offset %d", ErrCorrupt, seg.Name, off), closeErr)
			}
			if seq >= fromSeq {
				out = append(out, Record{Seq: seq, Payload: payload})
			}
			off += frameSize
			seq++
		}

		if err := f.Close(); err != nil {
			return nil, err
		}
		expectedNextSeq = seq
	}

	return out, nil
}

func (l *FileLog) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	if l.active == nil {
		return nil
	}
	err := l.active.Close()
	l.active = nil
	return err
}

func binaryUint32LE(b []byte) uint32 {
	return uint32(b[0]) | uint32(b[1])<<8 | uint32(b[2])<<16 | uint32(b[3])<<24
}
