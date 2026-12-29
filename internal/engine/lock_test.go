package engine

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
)

func TestRunLockExcludesSecondWriterAndPreservesLockFile(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	runID := "run-lock-1"
	dir := runDir(dataDir, runID)

	lk1, err := acquireRunLock(dir)
	if err != nil {
		t.Fatalf("acquire lock 1: %v", err)
	}

	locked, err := IsLocked(dataDir, runID)
	if err != nil || !locked {
		t.Fatalf("IsLocked while held = (%v, %v), want (true, nil)", locked, err)
	}

	if _, err := acquireRunLock(dir); !errors.Is(err, ErrRunLocked) {
		t.Fatalf("second acquire = %v, want ErrRunLocked", err)
	}

	if err := lk1.Release(); err != nil {
		t.Fatalf("release lock 1: %v", err)
	}

	// LOCK file must NEVER be deleted or renamed.
	if _, err := os.Stat(filepath.Join(dir, "LOCK")); err != nil {
		t.Fatalf("LOCK file missing after release: %v", err)
	}

	locked, err = IsLocked(dataDir, runID)
	if err != nil || locked {
		t.Fatalf("IsLocked after release = (%v, %v), want (false, nil)", locked, err)
	}

	// Re-acquiring succeeds.
	lk2, err := acquireRunLock(dir)
	if err != nil {
		t.Fatalf("re-acquire lock: %v", err)
	}
	if err := lk2.Release(); err != nil {
		t.Fatalf("release lock 2: %v", err)
	}
}

func TestVerifyRunReportsLockHeldAndTreatsPartialTailAsInProgress(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	runID := "run-live-tail"
	dir := runDir(dataDir, runID)

	lk, err := acquireRunLock(dir)
	if err != nil {
		t.Fatalf("acquire lock: %v", err)
	}
	defer func() { _ = lk.Release() }()

	wal, err := eventlog.Open(dir, eventlog.Options{RunID: runID, SyncMode: eventlog.SyncAlways})
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	raw := []byte(`{"seq":1,"type":"run_started","schema_version":1,"ts":"2026-12-29T00:00:00Z","payload":{"task":"t","config":{"model":"m1"},"config_hash":"h","limits":{}}}`)
	if _, err := wal.Append(raw); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("close wal: %v", err)
	}

	// Simulate an in-flight partial frame appended at the tail while LOCK is held.
	segPath := filepath.Join(dir, "segment-000001.wal")
	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open seg: %v", err)
	}
	if _, err := f.Write([]byte{0x10, 0x00, 0x00}); err != nil {
		_ = f.Close()
		t.Fatalf("write partial tail: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close seg: %v", err)
	}

	rep, err := VerifyRun(dataDir, runID)
	if err != nil {
		t.Fatalf("VerifyRun while locked failed: %v", err)
	}
	if !rep.WAL.LockHeld || !rep.WAL.InProgress || !rep.WAL.PartialTail || !rep.WAL.OK {
		t.Fatalf("unexpected verify report while locked: %+v", rep.WAL)
	}

	if err := lk.Release(); err != nil {
		t.Fatalf("release lock: %v", err)
	}
	repUnlocked, err := VerifyRun(dataDir, runID)
	if !errors.Is(err, eventlog.ErrTornTail) {
		t.Fatalf("VerifyRun unlocked with torn tail = (%+v, %v), want ErrTornTail", repUnlocked.WAL, err)
	}
	if repUnlocked.WAL.LockHeld {
		t.Fatalf("expected LockHeld=false after release")
	}
}
