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
