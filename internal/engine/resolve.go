package engine

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/failpoint"
	"github.com/thisaruRasanjana/agentwal/internal/state"
)

// ResolveConfig configures an operator resolution of an in-doubt tool call.
type ResolveConfig struct {
	DataDir      string
	RunID        string
	CallID       string
	Decision     string // succeeded, failed, or retry
	ResultText   string // required when Decision == succeeded
	ErrorMessage string // required when Decision == failed
	Note         string // optional note (e.g. override justification for retry)
	SyncMode     eventlog.SyncMode
	SegmentBytes int64
	Clock        func() time.Time
}

// Resolve records an operator decision for an in-doubt tool call.
// The run remains in NeedsAttention until no call is still in doubt.
func Resolve(cfg ResolveConfig) (res RunResult, err error) {
	if cfg.RunID == "" {
		return RunResult{}, errors.New("engine: empty run id")
	}
	if cfg.CallID == "" {
		return RunResult{}, errors.New("engine: empty call id")
	}
	switch cfg.Decision {
	case events.ResolveSucceeded:
		if cfg.ResultText == "" {
			return RunResult{}, errors.New("engine: resolve --succeeded requires result text")
		}
	case events.ResolveFailed:
		if cfg.ErrorMessage == "" {
			return RunResult{}, errors.New("engine: resolve --failed requires error message")
		}
	case events.ResolveRetry:
	default:
		return RunResult{}, fmt.Errorf("engine: invalid resolve decision %q", cfg.Decision)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	rDir := runDir(cfg.DataDir, cfg.RunID)
	if err := ensureRunDirExists(rDir); err != nil {
		return RunResult{}, err
	}
	lk, err := acquireRunLock(rDir)
	if err != nil {
		return RunResult{}, err
	}
	defer func() {
		if relErr := lk.Release(); relErr != nil && err == nil {
			err = relErr
		}
	}()

	if err := ensureRunStarted(rDir, cfg.RunID); err != nil {
		return RunResult{}, err
	}

	wal, err := eventlog.Open(rDir, eventlog.Options{
		RunID:        cfg.RunID,
		SyncMode:     cfg.SyncMode,
		SegmentBytes: cfg.SegmentBytes,
	})
	if err != nil {
		return RunResult{}, err
	}
	defer func() {
		if closeErr := wal.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	recs, err := wal.Read(1)
	if err != nil {
		return RunResult{}, err
	}
	envs := make([]events.Envelope, 0, len(recs))
	for _, rec := range recs {
		env, err := events.Decode(rec.Payload)
		if err != nil {
			return RunResult{}, fmt.Errorf("engine: decode seq %d: %w", rec.Seq, err)
		}
		envs = append(envs, env)
	}
	st, err := state.Fold(envs)
	if err != nil {
		return RunResult{}, err
	}

	cs, ok := st.Calls[cfg.CallID]
	if !ok {
		return RunResult{}, fmt.Errorf("engine: unknown call id %q", cfg.CallID)
	}
	if cs.Status != state.CallInDoubt && cs.Status != state.CallIntended {
		return RunResult{}, fmt.Errorf("engine: call %q is not in doubt (status=%s)", cfg.CallID, cs.Status)
	}

	env, err := events.NewEnvelope(st.LastSeq+1, events.ToolCallResolved, clock().UTC(), events.ToolCallResolvedPayload{
		CallID:       cfg.CallID,
		Decision:     cfg.Decision,
		ResultText:   cfg.ResultText,
		ErrorMessage: cfg.ErrorMessage,
		Note:         cfg.Note,
	})
	if err != nil {
		return RunResult{}, err
	}
	raw, err := events.Encode(env)
	if err != nil {
		return RunResult{}, err
	}
	failpoint.Hit("before_resolve_append")
	failpoint.SetPendingEvent("resolve")
	defer failpoint.SetPendingEvent("")
	if _, err := wal.Append(raw); err != nil {
		return RunResult{}, err
	}
	if cfg.SyncMode != eventlog.SyncAlways {
		if err := wal.Sync(); err != nil {
			return RunResult{}, err
		}
	}
	failpoint.Hit("after_resolve_sync_before_return")

	next, err := state.Apply(st, env)
	if err != nil {
		return RunResult{}, err
	}
	remaining := sortedInDoubtIDs(next)
	return RunResult{
		RunID:        cfg.RunID,
		State:        next,
		InDoubtCalls: remaining,
	}, nil
}

func ensureRunDirExists(dir string) error {
	fi, err := os.Stat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: run directory does not exist", ErrNoRunStarted)
		}
		return err
	}
	if !fi.IsDir() {
		return fmt.Errorf("%w: run path is not a directory", ErrNoRunStarted)
	}
	return nil
}

// ensureRunStarted performs a strictly read-only check before Resume or Resolve
// opens the WAL, so empty logs or logs missing run_started are rejected without
// creating, truncating, or appending anything.
func ensureRunStarted(dir, runID string) error {
	recs, err := eventlog.ReadAll(dir, eventlog.VerifyOptions{RunID: runID})
	if err != nil && !errors.Is(err, eventlog.ErrTornTail) {
		return err
	}
	if len(recs) == 0 {
		return fmt.Errorf("%w: empty log", ErrNoRunStarted)
	}
	env, derr := events.Decode(recs[0].Payload)
	if derr != nil {
		return derr
	}
	if env.Type != events.RunStarted {
		return fmt.Errorf("%w: first event is %q", ErrNoRunStarted, env.Type)
	}
	return nil
}

func sortedInDoubtIDs(st state.RunState) []string {
	var calls []*state.CallState
	for _, cs := range st.Calls {
		if cs.Status == state.CallInDoubt {
			calls = append(calls, cs)
		}
	}
	sort.Slice(calls, func(i, j int) bool {
		if calls[i].Step != calls[j].Step {
			return calls[i].Step < calls[j].Step
		}
		if calls[i].Position != calls[j].Position {
			return calls[i].Position < calls[j].Position
		}
		return calls[i].CallID < calls[j].CallID
	})
	ids := make([]string, 0, len(calls))
	for _, cs := range calls {
		ids = append(ids, cs.CallID)
	}
	return ids
}
