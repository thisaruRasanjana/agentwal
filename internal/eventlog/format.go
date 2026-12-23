package eventlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const (
	// Magic identifies an agentwal WAL segment file.
	Magic = "AWAL"
	// FormatVersion is the on-disk segment format version (independent of event schema_version).
	FormatVersion uint16 = 1

	// DefaultSegmentBytes is the default segment rotation threshold (64 MiB).
	DefaultSegmentBytes int64 = 64 << 20
	// DefaultMaxRecordSize is the default hard cap per record payload (16 MiB).
	DefaultMaxRecordSize uint32 = 16 << 20

	recordHeaderSize    = 8 // length u32 LE + crc32c u32 LE
	segHeaderPrefixSize = 4 + 2 + 2 + 8 + 2
	segHeaderCRCSize    = 4
	maxRunIDLen         = 256
	maxSegHeaderSize    = segHeaderPrefixSize + maxRunIDLen + segHeaderCRCSize
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

type segmentHeader struct {
	Version  uint16
	Flags    uint16
	FirstSeq uint64
	RunID    string
	Size     int64
}

type segmentFile struct {
	Number uint64
	Name   string
	Path   string
}

func segmentFilename(num uint64) string {
	return fmt.Sprintf("segment-%06d.wal", num)
}

func parseSegmentNumber(name string) (uint64, bool) {
	if !strings.HasPrefix(name, "segment-") || !strings.HasSuffix(name, ".wal") {
		return 0, false
	}
	numStr := strings.TrimSuffix(strings.TrimPrefix(name, "segment-"), ".wal")
	if len(numStr) < 6 {
		return 0, false
	}
	n, err := strconv.ParseUint(numStr, 10, 64)
	if err != nil || n == 0 {
		return 0, false
	}
	return n, true
}

func listSegments(fs FS, dir string) ([]segmentFile, error) {
	entries, err := fs.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var segs []segmentFile
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		num, ok := parseSegmentNumber(e.Name())
		if !ok {
			continue
		}
		segs = append(segs, segmentFile{
			Number: num,
			Name:   e.Name(),
			Path:   filepath.Join(dir, e.Name()),
		})
	}
	sort.Slice(segs, func(i, j int) bool {
		return segs[i].Number < segs[j].Number
	})
	return segs, nil
}

func encodeSegmentHeader(runID string, firstSeq uint64) []byte {
	hdrLen := segHeaderPrefixSize + len(runID) + segHeaderCRCSize
	buf := make([]byte, hdrLen)
	copy(buf[0:4], Magic)
	binary.LittleEndian.PutUint16(buf[4:6], FormatVersion)
	binary.LittleEndian.PutUint16(buf[6:8], 0) // flags
	binary.LittleEndian.PutUint64(buf[8:16], firstSeq)
	binary.LittleEndian.PutUint16(buf[16:18], uint16(len(runID)))
	copy(buf[18:18+len(runID)], runID)
	crc := crc32.Checksum(buf[:hdrLen-segHeaderCRCSize], castagnoliTable)
	binary.LittleEndian.PutUint32(buf[hdrLen-segHeaderCRCSize:hdrLen], crc)
	return buf
}

// decodeSegmentHeader reads and validates the segment header at offset 0.
// It returns incomplete=true only when the file is shorter than a full header
// or consists purely of zero bytes up to maxSegHeaderSize (typical of a crash
// during segment creation/header write).
func decodeSegmentHeader(f File, fileSize int64, expectedRunID string) (hdr segmentHeader, incomplete bool, err error) {
	if fileSize < segHeaderPrefixSize {
		return segmentHeader{}, true, nil
	}

	var prefix [segHeaderPrefixSize]byte
	if _, err := f.ReadAt(prefix[:], 0); err != nil && !errors.Is(err, io.EOF) {
		return segmentHeader{}, false, err
	}

	if allZero(prefix[:]) && fileSize <= maxSegHeaderSize {
		rest := make([]byte, fileSize-segHeaderPrefixSize)
		if len(rest) > 0 {
			if _, err := f.ReadAt(rest, segHeaderPrefixSize); err != nil && !errors.Is(err, io.EOF) {
				return segmentHeader{}, false, err
			}
		}
		if allZero(rest) {
			return segmentHeader{}, true, nil
		}
	}

	if string(prefix[0:4]) != Magic {
		return segmentHeader{}, false, fmt.Errorf("%w: bad segment magic %q", ErrCorrupt, string(prefix[0:4]))
	}
	ver := binary.LittleEndian.Uint16(prefix[4:6])
	if ver != FormatVersion {
		return segmentHeader{}, false, fmt.Errorf("%w: unsupported segment format version %d", ErrCorrupt, ver)
	}
	flags := binary.LittleEndian.Uint16(prefix[6:8])
	if flags != 0 {
		return segmentHeader{}, false, fmt.Errorf("%w: unsupported segment flags %d", ErrCorrupt, flags)
	}
	firstSeq := binary.LittleEndian.Uint64(prefix[8:16])
	runIDLen := int(binary.LittleEndian.Uint16(prefix[16:18]))
	if runIDLen > maxRunIDLen {
		return segmentHeader{}, false, fmt.Errorf("%w: segment run_id length %d exceeds cap %d", ErrCorrupt, runIDLen, maxRunIDLen)
	}

	totalLen := int64(segHeaderPrefixSize + runIDLen + segHeaderCRCSize)
	if fileSize < totalLen {
		return segmentHeader{}, true, nil
	}

	full := make([]byte, totalLen)
	if _, err := f.ReadAt(full, 0); err != nil {
		return segmentHeader{}, false, err
	}
	wantCRC := binary.LittleEndian.Uint32(full[totalLen-segHeaderCRCSize : totalLen])
	gotCRC := crc32.Checksum(full[:totalLen-segHeaderCRCSize], castagnoliTable)
	if gotCRC != wantCRC {
		return segmentHeader{}, false, fmt.Errorf("%w: segment header CRC mismatch (got 0x%08x, want 0x%08x)", ErrCorrupt, gotCRC, wantCRC)
	}

	if firstSeq == 0 {
		return segmentHeader{}, false, fmt.Errorf("%w: segment first_seq is 0", ErrSeqDiscontinuity)
	}

	runID := string(full[segHeaderPrefixSize : segHeaderPrefixSize+runIDLen])
	if expectedRunID != "" && runID != expectedRunID {
		return segmentHeader{}, false, fmt.Errorf("%w: segment run_id %q does not match expected %q", ErrCorrupt, runID, expectedRunID)
	}

	return segmentHeader{
		Version:  ver,
		Flags:    flags,
		FirstSeq: firstSeq,
		RunID:    runID,
		Size:     totalLen,
	}, false, nil
}

func encodeRecord(payload []byte) []byte {
	frame := make([]byte, recordHeaderSize+len(payload))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[4:8], crc32.Checksum(payload, castagnoliTable))
	copy(frame[recordHeaderSize:], payload)
	return frame
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func writeAll(f File, p []byte) error {
	for len(p) > 0 {
		n, err := f.Write(p)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}
