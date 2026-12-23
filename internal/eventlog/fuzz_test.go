package eventlog

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

// FuzzReadLog mutates valid seeded logs (single-segment, multi-segment rotated,
// and a record right at the length-cap boundary) with random truncations and
// bit flips.
//
// Invariant: Open/Read and Verify must return a valid contiguous prefix of the
// original payloads or an error. They must never panic and never return a
// damaged record.
func FuzzReadLog(f *testing.F) {
	const runID = "fuzz-run"
	const maxRec uint32 = 256

	origPayloads := [][]byte{
		[]byte("alpha"),
		[]byte("beta-second-record"),
		bytes.Repeat([]byte("C"), int(maxRec)), // exact length-cap boundary
		[]byte("delta-after-cap"),
	}

	buildSegBytes := func(firstSeq uint64, payloads [][]byte) []byte {
		var buf bytes.Buffer
		buf.Write(encodeSegmentHeader(runID, firstSeq))
		table := crc32.MakeTable(crc32.Castagnoli)
		for _, p := range payloads {
			var hdr [recordHeaderSize]byte
			binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(p)))
			binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(p, table))
			buf.Write(hdr[:])
			buf.Write(p)
		}
		return buf.Bytes()
	}

	single := buildSegBytes(1, origPayloads)
	seg1 := buildSegBytes(1, origPayloads[:2])
	seg2 := buildSegBytes(3, origPayloads[2:])

	// Seed 1: single segment with record at exact length-cap boundary.
	f.Add(false, uint16(len(single)), uint16(0), byte(0), uint16(0), byte(0))
	// Seed 2: multi-segment rotated log, bit flip in seg1 header/body.
	f.Add(true, uint16(len(seg1)+len(seg2)), uint16(5), byte(0x01), uint16(0), byte(0))
	// Seed 3: multi-segment with torn tail in seg2.
	f.Add(true, uint16(len(seg1)+len(seg2)-3), uint16(0), byte(0), uint16(0), byte(0))
	// Seed 4: length-cap boundary record with flipped length byte.
	f.Add(true, uint16(len(seg1)+len(seg2)), uint16(len(seg1)+len(encodeSegmentHeader(runID, 3))), byte(0xFF), uint16(0), byte(0))
	// Seed 5: torn trailing segment header.
	f.Add(true, uint16(len(seg1)+4), uint16(0), byte(0), uint16(0), byte(0))

	f.Fuzz(func(t *testing.T, multiSeg bool, cutLen uint16, flip1At uint16, flip1Mask byte, flip2At uint16, flip2Mask byte) {
		var s1, s2 []byte
		if multiSeg {
			s1 = append([]byte(nil), seg1...)
			s2 = append([]byte(nil), seg2...)
		} else {
			s1 = append([]byte(nil), single...)
		}

		combined := make([]byte, 0, len(s1)+len(s2))
		combined = append(combined, s1...)
		combined = append(combined, s2...)

		if flip1Mask != 0 {
			combined[int(flip1At)%len(combined)] ^= flip1Mask
		}
		if flip2Mask != 0 {
			combined[int(flip2At)%len(combined)] ^= flip2Mask
		}

		cut := int(cutLen)
		if cut > len(combined) {
			cut = len(combined)
		}
		combined = combined[:cut]

		d := t.TempDir()
		split := len(s1)
		if split > len(combined) {
			split = len(combined)
		}
		if err := os.WriteFile(filepath.Join(d, "segment-000001.wal"), combined[:split], 0o644); err != nil {
			t.Fatalf("write seg1: %v", err)
		}
		if len(combined) > split {
			if err := os.WriteFile(filepath.Join(d, "segment-000002.wal"), combined[split:], 0o644); err != nil {
				t.Fatalf("write seg2: %v", err)
			}
		}

		_, _ = Verify(d, VerifyOptions{
			RunID:         runID,
			MaxRecordSize: maxRec,
		})

		l, err := Open(d, Options{
			RunID:         runID,
			MaxRecordSize: maxRec,
			SyncMode:      SyncNone,
		})
		if err != nil {
			return
		}
		defer func() { _ = l.Close() }()

		recs, err := l.Read(1)
		if err != nil {
			t.Fatalf("read after successful open failed: %v", err)
		}
		if len(recs) > len(origPayloads) {
			t.Fatalf("got %d records, more than original %d", len(recs), len(origPayloads))
		}
		for i, r := range recs {
			if r.Seq != uint64(i+1) {
				t.Fatalf("non-contiguous seq at %d: got %d, want %d", i, r.Seq, i+1)
			}
			if !bytes.Equal(r.Payload, origPayloads[i]) {
				t.Fatalf("damaged record at seq %d: got %q, want %q", r.Seq, r.Payload, origPayloads[i])
			}
		}
	})
}

// FuzzReadArbitrary feeds completely arbitrary bytes into Verify and Open to
// confirm the reader never panics, allocates past MaxRecordSize, or yields
// non-contiguous sequence numbers.
func FuzzReadArbitrary(f *testing.F) {
	const runID = "fuzz-raw"
	const maxRec uint32 = 256

	f.Add(encodeSegmentHeader(runID, 1), []byte(nil))
	f.Add([]byte("garbage"), []byte("more"))
	f.Add(encodeSegmentHeader(runID, 1), encodeSegmentHeader(runID, 1))

	f.Fuzz(func(t *testing.T, s1, s2 []byte) {
		d := t.TempDir()
		if len(s1) > 0 {
			if err := os.WriteFile(filepath.Join(d, "segment-000001.wal"), s1, 0o644); err != nil {
				t.Fatalf("write seg1: %v", err)
			}
		}
		if len(s2) > 0 {
			if err := os.WriteFile(filepath.Join(d, "segment-000002.wal"), s2, 0o644); err != nil {
				t.Fatalf("write seg2: %v", err)
			}
		}
		_, _ = Verify(d, VerifyOptions{RunID: runID, MaxRecordSize: maxRec})
		l, err := Open(d, Options{RunID: runID, MaxRecordSize: maxRec, SyncMode: SyncNone})
		if err != nil {
			return
		}
		defer func() { _ = l.Close() }()
		recs, err := l.Read(1)
		if err != nil {
			t.Fatalf("read after open: %v", err)
		}
		for i, r := range recs {
			if r.Seq != uint64(i+1) {
				t.Fatalf("non-contiguous seq: idx %d seq %d", i, r.Seq)
			}
			if uint32(len(r.Payload)) > maxRec {
				t.Fatalf("payload exceeded cap: %d > %d", len(r.Payload), maxRec)
			}
		}
	})
}
