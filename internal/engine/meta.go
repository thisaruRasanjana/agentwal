package engine

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
)

// Meta is the immutable metadata file stored at <run_dir>/meta.json.
type Meta struct {
	RunID       string    `json:"run_id"`
	CreatedAt   time.Time `json:"created_at"`
	ConfigHash  string    `json:"config_hash"`
	ParentRunID string    `json:"parent_run_id,omitempty"`
	ForkSeq     uint64    `json:"fork_seq,omitempty"`
}

func runDir(dataDir, runID string) string {
	return filepath.Join(dataDir, "runs", runID)
}

func blobsDir(dataDir string) string {
	return filepath.Join(dataDir, "blobs")
}

// writeMetaAtomic writes meta.json via temp file, fsync, rename, and dir fsync.
func writeMetaAtomic(dir string, m Meta) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	tmp, err := os.CreateTemp(dir, ".meta.tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	for len(raw) > 0 {
		n, err := tmp.Write(raw)
		if err != nil {
			closeErr := tmp.Close()
			return errors.Join(err, closeErr)
		}
		if n <= 0 {
			closeErr := tmp.Close()
			return errors.Join(io.ErrShortWrite, closeErr)
		}
		raw = raw[n:]
	}
	if err := tmp.Sync(); err != nil {
		closeErr := tmp.Close()
		return errors.Join(err, closeErr)
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	dst := filepath.Join(dir, "meta.json")
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	cleanup = false
	return syncDir(dir)
}

// ReadMeta reads <dataDir>/runs/<runID>/meta.json.
func ReadMeta(dataDir, runID string) (Meta, error) {
	var m Meta
	raw, err := os.ReadFile(filepath.Join(runDir(dataDir, runID), "meta.json"))
	if err != nil {
		return m, err
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return m, err
	}
	return m, nil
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
