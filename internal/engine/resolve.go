package engine

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
	"github.com/thisaruRasanjana/agentwal/internal/events"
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
	lk, err := acquireRunLock(rDir)
	if err != nil {
		return RunResult{}, err
	}
	defer func() {
		if relErr := lk.Release(); relErr != nil && err == nil {
			err = relErr
		}
	}()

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
	if _, err := wal.Append(raw); err != nil {
		return RunResult{}, err
	}
	if cfg.SyncMode != eventlog.SyncAlways {
		if err := wal.Sync(); err != nil {
			return RunResult{}, err
		}
	}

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
