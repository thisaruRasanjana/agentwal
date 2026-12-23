package blobstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPutGetVerifyRoundTrip(t *testing.T) {
	root := filepath.Join(t.TempDir(), "blobs")
	s, err := Open(root)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	data := []byte("hello durable content-addressed world")
	sum := sha256.Sum256(data)
	wantRef := Ref(hex.EncodeToString(sum[:]))

	ref, err := s.Put(data)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if ref != wantRef {
		t.Fatalf("ref = %q, want %q", ref, wantRef)
	}

	// Verify shard layout blobs/<aa>/<sha256>.
	shardPath := filepath.Join(root, string(ref[:2]), string(ref))
	if _, err := os.Stat(shardPath); err != nil {
		t.Fatalf("expected blob at %s: %v", shardPath, err)
	}

	has, err := s.Has(ref)
	if err != nil || !has {
		t.Fatalf("has = (%v, %v), want (true, nil)", has, err)
	}

	got, err := s.Get(ref)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("get = %q, want %q", got, data)
	}

	if err := s.Verify(ref); err != nil {
		t.Fatalf("verify: %v", err)
	}

	// Idempotent second Put returns same ref without error.
	ref2, err := s.Put(data)
	if err != nil || ref2 != ref {
		t.Fatalf("second put = (%q, %v), want (%q, nil)", ref2, err, ref)
	}
}

func TestGetAndVerifyDetectBitRot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "blobs")
	s, err := Open(root)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	ref, err := s.Put([]byte("important payload bytes"))
	if err != nil {
		t.Fatalf("put: %v", err)
	}

	blobPath := filepath.Join(root, string(ref[:2]), string(ref))
	b, err := os.ReadFile(blobPath)
	if err != nil {
		t.Fatalf("read raw: %v", err)
	}
	b[0] ^= 0x01
	if err := os.WriteFile(blobPath, b, 0o644); err != nil {
		t.Fatalf("corrupt raw: %v", err)
	}

	if _, err := s.Get(ref); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("get corrupted blob: got %v, want ErrIntegrity", err)
	}
	if err := s.Verify(ref); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("verify corrupted blob: got %v, want ErrIntegrity", err)
	}
}

func TestInvalidRefRejected(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "blobs"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	badRefs := []Ref{
		"",
		"not-hex",
		"../../etc/passwd",
		Ref(strings.Repeat("A", 64)), // uppercase rejected
		Ref(strings.Repeat("a", 63)),
		Ref(strings.Repeat("a", 65)),
	}
	for _, r := range badRefs {
		if _, err := s.Get(r); !errors.Is(err, ErrInvalidRef) {
			t.Fatalf("get(%q) = %v, want ErrInvalidRef", r, err)
		}
		if _, err := s.Has(r); !errors.Is(err, ErrInvalidRef) {
			t.Fatalf("has(%q) = %v, want ErrInvalidRef", r, err)
		}
		if err := s.Verify(r); !errors.Is(err, ErrInvalidRef) {
			t.Fatalf("verify(%q) = %v, want ErrInvalidRef", r, err)
		}
	}
}

func TestPutLeavesNoTempFilesOnSuccess(t *testing.T) {
	root := filepath.Join(t.TempDir(), "blobs")
	s, err := Open(root)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	ref, err := s.Put([]byte("clean"))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	entries, err := os.ReadDir(filepath.Join(root, string(ref[:2])))
	if err != nil {
		t.Fatalf("readdir shard: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != string(ref) {
		t.Fatalf("unexpected shard contents: %v", entries)
	}
}
