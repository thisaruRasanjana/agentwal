package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

func TestResumeAndResolveRejectLogWithoutRunStartedAndWriteNothing(t *testing.T) {
	// Case 1: Empty run directory (no segments, no meta.json).
	t.Run("empty_dir", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		runID := "run-empty"
		rDir := runDir(dataDir, runID)
		if err := os.MkdirAll(rDir, 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}

		if _, err := Resume(context.Background(), ResumeConfig{
			DataDir:  dataDir,
			RunID:    runID,
			Provider: llm.NewScriptedProvider(),
			Tools:    tools.NewRegistry(),
		}); !errors.Is(err, ErrNoRunStarted) {
			t.Fatalf("Resume empty dir err = %v, want ErrNoRunStarted", err)
		}
		if _, err := Resolve(ResolveConfig{
			DataDir:    dataDir,
			RunID:      runID,
			CallID:     "s1-c0",
			Decision:   events.ResolveSucceeded,
			ResultText: "ok",
		}); !errors.Is(err, ErrNoRunStarted) {
			t.Fatalf("Resolve empty dir err = %v, want ErrNoRunStarted", err)
		}

		// Must not have created any segment or meta.json (only LOCK from flock check is allowed,
		// or nothing at all if checked before creating anything).
		entries, err := os.ReadDir(rDir)
		if err != nil {
			t.Fatalf("readdir: %v", err)
		}
		for _, e := range entries {
			if e.Name() != lockFileName {
				t.Fatalf("unexpected file written into empty run dir: %s", e.Name())
			}
		}
	})

	// Case 2: Non-empty WAL whose first event is NOT run_started.
	t.Run("missing_run_started_event", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		runID := "run-no-start"
		rDir := runDir(dataDir, runID)
		wal, err := eventlog.Open(rDir, eventlog.Options{RunID: runID, SyncMode: eventlog.SyncAlways})
		if err != nil {
			t.Fatalf("open wal: %v", err)
		}
		env, err := events.NewEnvelope(1, events.RunResumed, time.Now().UTC(), events.RunResumedPayload{})
		if err != nil {
			t.Fatalf("envelope: %v", err)
		}
		raw, err := events.Encode(env)
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if _, err := wal.Append(raw); err != nil {
			t.Fatalf("append: %v", err)
		}
		if err := wal.Close(); err != nil {
			t.Fatalf("close wal: %v", err)
		}

		segPath := filepath.Join(rDir, "segment-000001.wal")
		before, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("read before: %v", err)
		}

		if _, err := Resume(context.Background(), ResumeConfig{
			DataDir:  dataDir,
			RunID:    runID,
			Provider: llm.NewScriptedProvider(),
			Tools:    tools.NewRegistry(),
		}); !errors.Is(err, ErrNoRunStarted) {
			t.Fatalf("Resume without run_started err = %v, want ErrNoRunStarted", err)
		}
		if _, err := Resolve(ResolveConfig{
			DataDir:    dataDir,
			RunID:      runID,
			CallID:     "s1-c0",
			Decision:   events.ResolveSucceeded,
			ResultText: "ok",
		}); !errors.Is(err, ErrNoRunStarted) {
			t.Fatalf("Resolve without run_started err = %v, want ErrNoRunStarted", err)
		}

		after, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatalf("read after: %v", err)
		}
		if string(before) != string(after) {
			t.Fatalf("WAL was modified (len %d -> %d) when rejecting log without run_started", len(before), len(after))
		}
	})

	// Case 3: Non-existent run directory must NOT even be created.
	t.Run("missing_dir", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		runID := "run-missing"
		if _, err := Resume(context.Background(), ResumeConfig{
			DataDir:  dataDir,
			RunID:    runID,
			Provider: llm.NewScriptedProvider(),
			Tools:    tools.NewRegistry(),
		}); !errors.Is(err, ErrNoRunStarted) {
			t.Fatalf("Resume missing dir err = %v, want ErrNoRunStarted", err)
		}
		if _, err := os.Stat(runDir(dataDir, runID)); !os.IsNotExist(err) {
			t.Fatalf("Resume created missing run dir: stat err = %v", err)
		}
	})
}
