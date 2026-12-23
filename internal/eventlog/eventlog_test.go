package eventlog

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestMemoryLogRoundTripAndReadFromSeq(t *testing.T) {
	l := NewMemoryLog()
	defer func() {
		if err := l.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	}()

	const n = 25
	for i := 1; i <= n; i++ {
		payload := []byte(fmt.Sprintf(`{"n":%d}`, i))
		seq, err := l.Append(payload)
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if seq != uint64(i) {
			t.Fatalf("got seq %d, want %d", seq, i)
		}
	}
	if err := l.Sync(); err != nil {
		t.Fatalf("sync: %v", err)
	}

	// Mutating caller slice must not affect stored payload.
	buf := []byte("original")
	seq, err := l.Append(buf)
	if err != nil {
		t.Fatalf("append mutable: %v", err)
	}
	buf[0] = 'X'

	recs, err := l.Read(10)
	if err != nil {
		t.Fatalf("read from 10: %v", err)
	}
	wantLen := (n - 10 + 1) + 1
	if len(recs) != wantLen {
		t.Fatalf("got %d records, want %d", len(recs), wantLen)
	}
	if recs[0].Seq != 10 {
		t.Fatalf("first seq = %d, want 10", recs[0].Seq)
	}
	last := recs[len(recs)-1]
	if last.Seq != seq || string(last.Payload) != "original" {
		t.Fatalf("last record = (%d, %q), want (%d, %q)", last.Seq, last.Payload, seq, "original")
	}

	// Read past end returns empty slice.
	empty, err := l.Read(seq + 1)
	if err != nil {
		t.Fatalf("read past end: %v", err)
	}
	if len(empty) != 0 {
		t.Fatalf("got %d records past end, want 0", len(empty))
	}
}

func TestFileLogRoundTripAndReopen(t *testing.T) {
	dir := t.TempDir()
	opts := Options{
		RunID:    "run-001",
		SyncMode: SyncAlways,
	}

	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	const n = 50
	for i := 1; i <= n; i++ {
		seq, err := l.Append([]byte(fmt.Sprintf("payload-%03d", i)))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if seq != uint64(i) {
			t.Fatalf("seq = %d, want %d", seq, i)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reopen and verify all records and next seq continuity.
	l2, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	recs, err := l2.Read(1)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(recs) != n {
		t.Fatalf("got %d records, want %d", len(recs), n)
	}
	for i, r := range recs {
		if r.Seq != uint64(i+1) {
			t.Fatalf("idx %d seq = %d, want %d", i, r.Seq, i+1)
		}
		want := fmt.Sprintf("payload-%03d", i+1)
		if string(r.Payload) != want {
			t.Fatalf("idx %d payload = %q, want %q", i, r.Payload, want)
		}
	}

	nextSeq, err := l2.Append([]byte("after-reopen"))
	if err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	if nextSeq != n+1 {
		t.Fatalf("next seq = %d, want %d", nextSeq, n+1)
	}
	if err := l2.Close(); err != nil {
		t.Fatalf("close 2: %v", err)
	}
}

func TestFileLogRotationAndCrossSegmentSeq(t *testing.T) {
	dir := t.TempDir()
	// Force rotation after every couple of records.
	opts := Options{
		RunID:        "run-rot",
		SyncMode:     SyncAlways,
		SegmentBytes: 120,
	}

	l, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	const n = 20
	for i := 1; i <= n; i++ {
		payload := bytes.Repeat([]byte{byte('a' + (i % 26))}, 40)
		seq, err := l.Append(payload)
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if seq != uint64(i) {
			t.Fatalf("seq = %d, want %d", seq, i)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	if len(entries) < 3 {
		t.Fatalf("expected multiple segments, got %d files", len(entries))
	}

	rep, err := Verify(dir, VerifyOptions{RunID: "run-rot"})
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	if !rep.OK || rep.ValidRecords != n || rep.LastSeq != n || rep.Segments < 3 {
		t.Fatalf("unexpected verify report: %+v", rep)
	}

	// Delete a middle segment and verify seq discontinuity is caught.
	mid := filepath.Join(dir, "segment-000002.wal")
	if err := os.Remove(mid); err != nil {
		t.Fatalf("remove middle segment: %v", err)
	}
	_, err = Verify(dir, VerifyOptions{RunID: "run-rot"})
	if !errors.Is(err, ErrSeqDiscontinuity) {
		t.Fatalf("verify with missing middle segment: got %v, want ErrSeqDiscontinuity", err)
	}
	if _, err := Open(dir, opts); !errors.Is(err, ErrSeqDiscontinuity) {
		t.Fatalf("open with missing middle segment: got %v, want ErrSeqDiscontinuity", err)
	}
}

func TestTruncateLastRecordEveryByteOffset(t *testing.T) {
	base := t.TempDir()
	opts := Options{RunID: "run-trunc", SyncMode: SyncAlways}
	l, err := Open(base, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for i := 1; i <= 5; i++ {
		if _, err := l.Append([]byte(fmt.Sprintf("record-%02d-data", i))); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	segPath := filepath.Join(base, "segment-000001.wal")
	full, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("read seg: %v", err)
	}

	lastPayloadLen := len("record-05-data")
	lastFrameLen := recordHeaderSize + lastPayloadLen
	lastStart := len(full) - lastFrameLen

	for cut := lastStart + 1; cut < len(full); cut++ {
		t.Run(fmt.Sprintf("cut_%d", cut-lastStart), func(t *testing.T) {
			d := t.TempDir()
			dst := filepath.Join(d, "segment-000001.wal")
			if err := os.WriteFile(dst, full[:cut], 0o644); err != nil {
				t.Fatalf("write truncated: %v", err)
			}

			// Verify with LockHeld=true treats partial tail as in-progress.
			rep, err := Verify(d, VerifyOptions{RunID: "run-trunc", LockHeld: true})
			if err != nil {
				t.Fatalf("verify lockHeld: %v", err)
			}
			if !rep.PartialTail || !rep.InProgress || !rep.OK {
				t.Fatalf("verify lockHeld report = %+v", rep)
			}

			// Verify with LockHeld=false reports torn tail.
			rep2, err := Verify(d, VerifyOptions{RunID: "run-trunc", LockHeld: false})
			if !errors.Is(err, ErrTornTail) {
				t.Fatalf("verify unlocked: got %v, want ErrTornTail", err)
			}
			if rep2.OK || !rep2.PartialTail || rep2.ValidRecords != 4 {
				t.Fatalf("verify unlocked report = %+v", rep2)
			}

			// Open repairs the tail by truncating to the last valid record.
			rl, err := Open(d, opts)
			if err != nil {
				t.Fatalf("open repair: %v", err)
			}
			recs, err := rl.Read(1)
			if err != nil {
				t.Fatalf("read repaired: %v", err)
			}
			if len(recs) != 4 {
				t.Fatalf("got %d records after repair, want 4", len(recs))
			}
			seq, err := rl.Append([]byte("record-05-replacement"))
			if err != nil {
				t.Fatalf("append after repair: %v", err)
			}
			if seq != 5 {
				t.Fatalf("seq after repair = %d, want 5", seq)
			}
			if err := rl.Close(); err != nil {
				t.Fatalf("close repaired: %v", err)
			}

			rep3, err := Verify(d, VerifyOptions{RunID: "run-trunc"})
			if err != nil || !rep3.OK || rep3.ValidRecords != 5 {
				t.Fatalf("verify after repair: err=%v rep=%+v", err, rep3)
			}
		})
	}
}

func TestTruncatedTrailingSegmentHeaderIsDeleted(t *testing.T) {
	base := t.TempDir()
	opts := Options{RunID: "run-hdr", SyncMode: SyncAlways}
	l, err := Open(base, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := l.Append([]byte("first")); err != nil {
		t.Fatalf("append 1: %v", err)
	}
	if _, err := l.Append([]byte("second")); err != nil {
		t.Fatalf("append 2: %v", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	seg1Bytes, err := os.ReadFile(filepath.Join(base, "segment-000001.wal"))
	if err != nil {
		t.Fatalf("read seg1: %v", err)
	}
	fullHdr := encodeSegmentHeader("run-hdr", 3)

	// Cut at 0 (empty file) through len(fullHdr)-1 (incomplete header).
	for cut := 0; cut < len(fullHdr); cut++ {
		t.Run(fmt.Sprintf("hdr_cut_%d", cut), func(t *testing.T) {
			d := t.TempDir()
			if err := os.WriteFile(filepath.Join(d, "segment-000001.wal"), seg1Bytes, 0o644); err != nil {
				t.Fatalf("write seg1: %v", err)
			}
			seg2 := filepath.Join(d, "segment-000002.wal")
			if err := os.WriteFile(seg2, fullHdr[:cut], 0o644); err != nil {
				t.Fatalf("write torn seg2: %v", err)
			}

			rl, err := Open(d, opts)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if _, err := os.Stat(seg2); !os.IsNotExist(err) {
				t.Fatalf("expected torn trailing segment to be deleted, stat err = %v", err)
			}
			recs, err := rl.Read(1)
			if err != nil || len(recs) != 2 {
				t.Fatalf("read: err=%v len=%d", err, len(recs))
			}
			seq, err := rl.Append([]byte("third"))
			if err != nil || seq != 3 {
				t.Fatalf("append after deleting torn seg2: err=%v seq=%d", err, seq)
			}
			if err := rl.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
		})
	}
}

func TestBitFlipInEveryByteOfLastRecord(t *testing.T) {
	base := t.TempDir()
	opts := Options{RunID: "run-flip", SyncMode: SyncAlways}
	l, err := Open(base, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := l.Append([]byte(fmt.Sprintf("item-%d", i))); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	full, err := os.ReadFile(filepath.Join(base, "segment-000001.wal"))
	if err != nil {
		t.Fatalf("read seg: %v", err)
	}
	lastStart := len(full) - (recordHeaderSize + len("item-3"))

	for i := lastStart; i < len(full); i++ {
		t.Run(fmt.Sprintf("flip_%d", i-lastStart), func(t *testing.T) {
			mut := append([]byte(nil), full...)
			mut[i] ^= 0x40
			d := t.TempDir()
			if err := os.WriteFile(filepath.Join(d, "segment-000001.wal"), mut, 0o644); err != nil {
				t.Fatalf("write mut: %v", err)
			}

			// Opening must either repair to the valid prefix of 2 records OR fail loudly as corrupt.
			// It must NEVER return record 3 damaged.
			rl, err := Open(d, opts)
			if err != nil {
				if !errors.Is(err, ErrCorrupt) {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			defer func() { _ = rl.Close() }()
			recs, err := rl.Read(1)
			if err != nil {
				t.Fatalf("read repaired: %v", err)
			}
			if len(recs) != 2 {
				t.Fatalf("got %d records, want 2", len(recs))
			}
			if string(recs[0].Payload) != "item-1" || string(recs[1].Payload) != "item-2" {
				t.Fatalf("unexpected records: %+v", recs)
			}
		})
	}
}

func TestBitFlipInEveryByteOfMiddleRecordAndSegmentHeaderIsFatal(t *testing.T) {
	// 1. Multi-segment log: EVERY byte flip in a non-last segment (header,
	//    length, CRC, payload) must be fatal.
	rotBase := t.TempDir()
	rotOpts := Options{RunID: "run-mid", SyncMode: SyncAlways, SegmentBytes: 60}
	rl, err := Open(rotBase, rotOpts)
	if err != nil {
		t.Fatalf("open rot: %v", err)
	}
	for i := 1; i <= 4; i++ {
		if _, err := rl.Append([]byte(fmt.Sprintf("item-%d-payload", i))); err != nil {
			t.Fatalf("append rot %d: %v", i, err)
		}
	}
	if err := rl.Close(); err != nil {
		t.Fatalf("close rot: %v", err)
	}
	seg1Full, err := os.ReadFile(filepath.Join(rotBase, "segment-000001.wal"))
	if err != nil {
		t.Fatalf("read seg1: %v", err)
	}
	seg2Full, err := os.ReadFile(filepath.Join(rotBase, "segment-000002.wal"))
	if err != nil {
		t.Fatalf("read seg2: %v", err)
	}
	for i := 0; i < len(seg1Full); i++ {
		mut := append([]byte(nil), seg1Full...)
		mut[i] ^= 0x01
		d := t.TempDir()
		if err := os.WriteFile(filepath.Join(d, "segment-000001.wal"), mut, 0o644); err != nil {
			t.Fatalf("write seg1 mut %d: %v", i, err)
		}
		if err := os.WriteFile(filepath.Join(d, "segment-000002.wal"), seg2Full, 0o644); err != nil {
			t.Fatalf("write seg2 %d: %v", i, err)
		}
		if _, err := Open(d, rotOpts); err == nil {
			t.Fatalf("non-last segment byte %d flip was accepted, want fatal error", i)
		}
		if _, err := Verify(d, VerifyOptions{RunID: "run-mid"}); err == nil {
			t.Fatalf("verify non-last segment byte %d flip was accepted, want fatal error", i)
		}
	}

	// 2. Single-segment log: every flip in the segment header or in the CRC /
	//    payload of middle records must be fatal. A flip in a middle record's
	//    length field that makes rem < length <= MaxRecordSize is
	//    indistinguishable from a torn write in [len | crc | payload] framing,
	//    so Open may either fail loudly or truncate to a valid prefix — never
	//    returning a damaged record.
	base := t.TempDir()
	opts := Options{RunID: "run-mid", SyncMode: SyncAlways}
	l, err := Open(base, opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	orig := []string{"item-1", "item-2", "item-3"}
	for _, s := range orig {
		if _, err := l.Append([]byte(s)); err != nil {
			t.Fatalf("append %q: %v", s, err)
		}
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	full, err := os.ReadFile(filepath.Join(base, "segment-000001.wal"))
	if err != nil {
		t.Fatalf("read seg: %v", err)
	}
	hdrLen := len(encodeSegmentHeader("run-mid", 1))
	rec1Start := hdrLen
	rec2Start := rec1Start + recordHeaderSize + len(orig[0])
	lastStart := rec2Start + recordHeaderSize + len(orig[1])

	isLengthByte := func(i int) bool {
		return (i >= rec1Start && i < rec1Start+4) || (i >= rec2Start && i < rec2Start+4)
	}

	for i := 0; i < lastStart; i++ {
		mut := append([]byte(nil), full...)
		mut[i] ^= 0x01
		d := t.TempDir()
		if err := os.WriteFile(filepath.Join(d, "segment-000001.wal"), mut, 0o644); err != nil {
			t.Fatalf("write mut %d: %v", i, err)
		}
		if _, err := Verify(d, VerifyOptions{RunID: "run-mid"}); err == nil {
			t.Fatalf("verify byte %d flip was silently accepted, want error", i)
		}
		ol, err := Open(d, opts)
		if !isLengthByte(i) {
			if err == nil {
				_ = ol.Close()
				t.Fatalf("byte %d flip was silently accepted, want fatal error", i)
			}
			continue
		}
		if err == nil {
			recs, rerr := ol.Read(1)
			_ = ol.Close()
			if rerr != nil {
				t.Fatalf("read after length-flip repair at byte %d: %v", i, rerr)
			}
			for idx, r := range recs {
				if string(r.Payload) != orig[idx] {
					t.Fatalf("damaged record at byte %d idx %d: got %q, want %q", i, idx, r.Payload, orig[idx])
				}
			}
		}
	}
}

func TestMaxRecordSizeRejectedWithoutGiantAlloc(t *testing.T) {
	d := t.TempDir()
	hdr := encodeSegmentHeader("run-cap", 1)
	var frame [recordHeaderSize]byte
	binary.LittleEndian.PutUint32(frame[0:4], DefaultMaxRecordSize+1)
	binary.LittleEndian.PutUint32(frame[4:8], crc32.Checksum(nil, crc32.MakeTable(crc32.Castagnoli)))

	data := append(hdr, frame[:]...)
	if err := os.WriteFile(filepath.Join(d, "segment-000001.wal"), data, 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	if _, err := Open(d, Options{RunID: "run-cap"}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("open: got %v, want ErrCorrupt", err)
	}
	if _, err := Verify(d, VerifyOptions{RunID: "run-cap"}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("verify: got %v, want ErrCorrupt", err)
	}

	// Exact cap boundary succeeds on round-trip with custom smaller cap.
	d2 := t.TempDir()
	const capSize uint32 = 256
	l, err := Open(d2, Options{RunID: "run-cap2", MaxRecordSize: capSize})
	if err != nil {
		t.Fatalf("open cap2: %v", err)
	}
	exact := bytes.Repeat([]byte("Z"), int(capSize))
	if _, err := l.Append(exact); err != nil {
		t.Fatalf("append exact cap: %v", err)
	}
	if _, err := l.Append(bytes.Repeat([]byte("Z"), int(capSize)+1)); !errors.Is(err, ErrRecordTooLarge) {
		t.Fatalf("append over cap: got %v, want ErrRecordTooLarge", err)
	}
	if err := l.Close(); err != nil {
		t.Fatalf("close cap2: %v", err)
	}
}

func TestSyncModes(t *testing.T) {
	for _, tc := range []struct {
		name         string
		mode         SyncMode
		appends      int
		wantSyncHits int64
	}{
		{"always", SyncAlways, 5, 5},
		{"batch", SyncBatch, 5, 0},
		{"none", SyncNone, 5, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ffs := newFaultFS()
			l, err := Open(t.TempDir(), Options{
				RunID:    "run-sync",
				SyncMode: tc.mode,
				FS:       ffs,
			})
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			// Reset count after segment creation + dir fsync.
			ffs.fileSyncs.Store(0)
			for i := 0; i < tc.appends; i++ {
				if _, err := l.Append([]byte("hi")); err != nil {
					t.Fatalf("append %d: %v", i, err)
				}
			}
			if got := ffs.fileSyncs.Load(); got != tc.wantSyncHits {
				t.Fatalf("fileSyncs = %d, want %d", got, tc.wantSyncHits)
			}
			if err := l.Sync(); err != nil {
				t.Fatalf("explicit sync: %v", err)
			}
			if err := l.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
		})
	}
}

func TestFsyncFailureIsFatalAndNeverRetried(t *testing.T) {
	ffs := newFaultFS()
	l, err := Open(t.TempDir(), Options{
		RunID:    "run-fsync-fail",
		SyncMode: SyncAlways,
		FS:       ffs,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	injected := errors.New("EIO on fsync")
	ffs.fileSyncErr = injected
	ffs.fileSyncs.Store(0)

	if _, err := l.Append([]byte("boom")); !errors.Is(err, ErrFatal) {
		t.Fatalf("first append after fsync error: got %v, want ErrFatal", err)
	}
	if got := ffs.fileSyncs.Load(); got != 1 {
		t.Fatalf("expected exactly 1 fsync attempt, got %d", got)
	}

	// Subsequent Sync and Append must fail immediately WITHOUT retrying fsync.
	if err := l.Sync(); !errors.Is(err, ErrFatal) {
		t.Fatalf("subsequent sync: got %v, want ErrFatal", err)
	}
	if _, err := l.Append([]byte("after")); !errors.Is(err, ErrFatal) {
		t.Fatalf("subsequent append: got %v, want ErrFatal", err)
	}
	if got := ffs.fileSyncs.Load(); got != 1 {
		t.Fatalf("fsync was retried! attempts = %d, want 1", got)
	}
	_ = l.Close()
}

func TestShortWriteErrorNotSwallowed(t *testing.T) {
	ffs := newFaultFS()
	l, err := Open(t.TempDir(), Options{
		RunID:    "run-short",
		SyncMode: SyncAlways,
		FS:       ffs,
	})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	ffs.shortWriteOnce = true

	if _, err := l.Append([]byte("hello world")); err == nil {
		t.Fatalf("expected short write error, got nil")
	}
	_ = l.Close()
}

// faultFS wraps the real OS filesystem and allows injecting sync/write faults.
type faultFS struct {
	base           FS
	fileSyncs      atomic.Int64
	dirSyncs       atomic.Int64
	fileSyncErr    error
	dirSyncErr     error
	shortWriteOnce bool
}

func newFaultFS() *faultFS {
	return &faultFS{base: osFS{}}
}

func (f *faultFS) OpenFile(name string, flag int, perm os.FileMode) (File, error) {
	wf, err := f.base.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: wf, parent: f}, nil
}

func (f *faultFS) ReadDir(name string) ([]os.DirEntry, error) { return f.base.ReadDir(name) }
func (f *faultFS) Remove(name string) error                   { return f.base.Remove(name) }
func (f *faultFS) MkdirAll(path string, perm os.FileMode) error {
	return f.base.MkdirAll(path, perm)
}
func (f *faultFS) SyncDir(dir string) error {
	f.dirSyncs.Add(1)
	if f.dirSyncErr != nil {
		return f.dirSyncErr
	}
	return f.base.SyncDir(dir)
}

type faultFile struct {
	File
	parent *faultFS
}

func (ff *faultFile) Write(p []byte) (int, error) {
	if ff.parent.shortWriteOnce && len(p) > 2 {
		ff.parent.shortWriteOnce = false
		n, err := ff.File.Write(p[:len(p)/2])
		if err != nil {
			return n, err
		}
		return n, io.ErrShortWrite
	}
	return ff.File.Write(p)
}

func (ff *faultFile) Sync() error {
	ff.parent.fileSyncs.Add(1)
	if ff.parent.fileSyncErr != nil {
		return ff.parent.fileSyncErr
	}
	return ff.File.Sync()
}
