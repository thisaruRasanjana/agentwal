package eventlog

import (
	"errors"
	"fmt"
	"os"
)

// VerifyOptions configures read-only log verification.
type VerifyOptions struct {
	RunID         string
	MaxRecordSize uint32 // 0 uses DefaultMaxRecordSize (16 MiB)
	LockHeld      bool   // true when the caller observed the writer LOCK is held
	FS            FS     // nil uses the real OS filesystem
}

// VerifyReport summarizes the result of Verify.
type VerifyReport struct {
	OK           bool
	RunID        string
	Segments     int
	ValidRecords uint64
	LastSeq      uint64
	LockHeld     bool
	PartialTail  bool
	InProgress   bool
	TailSegment  string
	TailOffset   int64
}

// Verify checks framing, segment header CRCs, record CRCs, length caps, and
// sequence continuity across all segments without taking a writer lock.
// If LockHeld is true, a partial tail on the last segment is reported as an
// in-progress write rather than corruption.
func Verify(dir string, opts VerifyOptions) (VerifyReport, error) {
	fs := opts.FS
	if fs == nil {
		fs = osFS{}
	}
	maxRec := opts.MaxRecordSize
	if maxRec == 0 {
		maxRec = DefaultMaxRecordSize
	}

	rep := VerifyReport{
		RunID:    opts.RunID,
		LockHeld: opts.LockHeld,
	}

	segs, err := listSegments(fs, dir)
	if err != nil {
		return rep, err
	}
	if len(segs) == 0 {
		rep.OK = true
		return rep, nil
	}

	expectedRunID := opts.RunID
	expectedNextSeq := uint64(1)

	for i, seg := range segs {
		isLast := i == len(segs)-1
		f, err := fs.OpenFile(seg.Path, os.O_RDONLY, 0o644)
		if err != nil {
			return rep, err
		}
		fi, err := f.Stat()
		if err != nil {
			closeErr := f.Close()
			return rep, errors.Join(err, closeErr)
		}
		fileSize := fi.Size()

		hdr, incomplete, err := decodeSegmentHeader(f, fileSize, expectedRunID)
		if err != nil {
			closeErr := f.Close()
			return rep, errors.Join(fmt.Errorf("%s: %w", seg.Name, err), closeErr)
		}
		if incomplete {
			closeErr := f.Close()
			if closeErr != nil {
				return rep, closeErr
			}
			if !isLast {
				return rep, fmt.Errorf("%w: incomplete header in non-last segment %s", ErrCorrupt, seg.Name)
			}
			rep.PartialTail = true
			rep.TailSegment = seg.Name
			rep.TailOffset = 0
			if opts.LockHeld {
				rep.OK = true
				rep.InProgress = true
				return rep, nil
			}
			return rep, fmt.Errorf("%w: incomplete trailing header in %s", ErrTornTail, seg.Name)
		}

		if expectedRunID == "" {
			expectedRunID = hdr.RunID
			rep.RunID = hdr.RunID
		}
		if hdr.FirstSeq != expectedNextSeq {
			closeErr := f.Close()
			return rep, errors.Join(
				fmt.Errorf("%w: segment %s starts at seq %d, expected %d", ErrSeqDiscontinuity, seg.Name, hdr.FirstSeq, expectedNextSeq),
				closeErr,
			)
		}

		validOff, count, torn, err := scanSegmentRecords(f, hdr.Size, fileSize, maxRec, isLast)
		closeErr := f.Close()
		if err != nil {
			return rep, errors.Join(fmt.Errorf("%s: %w", seg.Name, err), closeErr)
		}
		if closeErr != nil {
			return rep, closeErr
		}

		rep.Segments++
		rep.ValidRecords += count
		expectedNextSeq = hdr.FirstSeq + count
		rep.LastSeq = expectedNextSeq - 1

		if torn {
			rep.PartialTail = true
			rep.TailSegment = seg.Name
			rep.TailOffset = validOff
			if opts.LockHeld {
				rep.OK = true
				rep.InProgress = true
				return rep, nil
			}
			return rep, fmt.Errorf("%w: %s at offset %d", ErrTornTail, seg.Name, validOff)
		}
	}

	rep.OK = true
	return rep, nil
}

// ReadAll reads all valid records across all segments strictly read-only
// (never creates, truncates, or deletes files, and takes no writer lock).
// If opts.LockHeld is true and a partial tail is present on the last segment,
// it returns the valid prefix read so far without error.
func ReadAll(dir string, opts VerifyOptions) ([]Record, error) {
	fs := opts.FS
	if fs == nil {
		fs = osFS{}
	}
	maxRec := opts.MaxRecordSize
	if maxRec == 0 {
		maxRec = DefaultMaxRecordSize
	}

	segs, err := listSegments(fs, dir)
	if err != nil {
		return nil, err
	}
	if len(segs) == 0 {
		return nil, nil
	}

	expectedRunID := opts.RunID
	expectedNextSeq := uint64(1)
	var out []Record

	for i, seg := range segs {
		isLast := i == len(segs)-1
		f, err := fs.OpenFile(seg.Path, os.O_RDONLY, 0o644)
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
			return nil, errors.Join(fmt.Errorf("%s: %w", seg.Name, err), closeErr)
		}
		if incomplete {
			closeErr := f.Close()
			if closeErr != nil {
				return nil, closeErr
			}
			if isLast && opts.LockHeld {
				return out, nil
			}
			if isLast {
				return out, fmt.Errorf("%w: incomplete trailing header in %s", ErrTornTail, seg.Name)
			}
			return nil, fmt.Errorf("%w: incomplete header in non-last segment %s", ErrCorrupt, seg.Name)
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

		validOff, count, torn, err := scanSegmentRecords(f, hdr.Size, fileSize, maxRec, isLast)
		if err != nil {
			closeErr := f.Close()
			return nil, errors.Join(fmt.Errorf("%s: %w", seg.Name, err), closeErr)
		}
		off := hdr.Size
		seq := hdr.FirstSeq
		var hdrBuf [recordHeaderSize]byte
		for j := uint64(0); j < count; j++ {
			if _, err := f.ReadAt(hdrBuf[:], off); err != nil {
				closeErr := f.Close()
				return nil, errors.Join(err, closeErr)
			}
			length := binaryUint32LE(hdrBuf[0:4])
			payload := make([]byte, length)
			if length > 0 {
				if _, err := f.ReadAt(payload, off+recordHeaderSize); err != nil {
					closeErr := f.Close()
					return nil, errors.Join(err, closeErr)
				}
			}
			out = append(out, Record{Seq: seq, Payload: payload})
			off += int64(recordHeaderSize) + int64(length)
			seq++
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
		expectedNextSeq = seq
		if torn {
			if opts.LockHeld {
				return out, nil
			}
			return out, fmt.Errorf("%w: %s at offset %d", ErrTornTail, seg.Name, validOff)
		}
	}
	return out, nil
}
