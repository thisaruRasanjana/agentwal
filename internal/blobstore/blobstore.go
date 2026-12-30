package blobstore

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/thisaruRasanjana/agentwal/internal/failpoint"
)

// Ref is a lowercase 64-character hex SHA-256 content address.
type Ref string

// Sentinel errors returned by Store.
var (
	ErrInvalidRef = errors.New("blobstore: invalid blob reference")
	ErrIntegrity  = errors.New("blobstore: SHA-256 integrity mismatch")
)

// Store is a content-addressed blob store laid out as <root>/<aa>/<sha256>.
// Blobs are immutable and never garbage-collected in v1.
type Store struct {
	root string
}

// Open opens or creates a blob store rooted at root.
func Open(root string) (*Store, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	return &Store{root: root}, nil
}

// ValidateRef verifies that ref is a lowercase 64-character hex SHA-256 digest.
func ValidateRef(ref Ref) error {
	if len(ref) != 64 {
		return fmt.Errorf("%w: length %d != 64", ErrInvalidRef, len(ref))
	}
	for i := 0; i < len(ref); i++ {
		c := ref[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return fmt.Errorf("%w: invalid char %q at %d", ErrInvalidRef, c, i)
		}
	}
	return nil
}

func (s *Store) path(ref Ref) string {
	return filepath.Join(s.root, string(ref[:2]), string(ref))
}

// Put durably stores data using write-temp, fsync, rename, then directory fsync.
// The blob is guaranteed durable before Put returns.
func (s *Store) Put(data []byte) (Ref, error) {
	sum := sha256.Sum256(data)
	ref := Ref(hex.EncodeToString(sum[:]))
	dst := s.path(ref)

	if _, err := os.Stat(dst); err == nil {
		return ref, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	shardDir := filepath.Dir(dst)
	shardCreated := false
	if _, err := os.Stat(shardDir); errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(shardDir, 0o755); err != nil {
			return "", err
		}
		shardCreated = true
	} else if err != nil {
		return "", err
	}

	tmp, err := os.CreateTemp(shardDir, ".tmp-*")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	failpoint.HitFunc("during_blob_write", func() {
		if len(data) > 0 {
			_ = writeAll(tmp, data[:len(data)/2])
		}
	})
	if err := writeAll(tmp, data); err != nil {
		closeErr := tmp.Close()
		return "", errors.Join(err, closeErr)
	}
	if err := tmp.Sync(); err != nil {
		closeErr := tmp.Close()
		return "", errors.Join(err, closeErr)
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}

	if err := os.Rename(tmpPath, dst); err != nil {
		return "", err
	}
	cleanup = false

	if err := syncDir(shardDir); err != nil {
		return "", err
	}
	if shardCreated {
		if err := syncDir(s.root); err != nil {
			return "", err
		}
	}
	failpoint.Hit("after_blob_write_before_event_append")
	return ref, nil
}

// Get reads the blob referenced by ref and verifies its SHA-256 digest.
func (s *Store) Get(ref Ref) ([]byte, error) {
	if err := ValidateRef(ref); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(s.path(ref))
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(data)
	got := Ref(hex.EncodeToString(sum[:]))
	if got != ref {
		return nil, fmt.Errorf("%w: got %s, want %s", ErrIntegrity, got, ref)
	}
	return data, nil
}

// Has reports whether a blob file exists for ref.
func (s *Store) Has(ref Ref) (bool, error) {
	if err := ValidateRef(ref); err != nil {
		return false, err
	}
	_, err := os.Stat(s.path(ref))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

// Verify reads the blob and verifies its SHA-256 digest.
func (s *Store) Verify(ref Ref) error {
	_, err := s.Get(ref)
	return err
}

func writeAll(f *os.File, p []byte) error {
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

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return errors.Join(syncErr, closeErr)
	}
	return closeErr
}
