package engine

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/blobstore"
	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/state"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

// ErrNondeterminism is returned on resume when the recomputed LLM request hash
// does not match the hash recorded in the pending LLMRequested event.
var ErrNondeterminism = errors.New("engine: nondeterministic request hash mismatch")

// ResumeConfig configures Resume for an existing run.
type ResumeConfig struct {
	DataDir         string
	RunID           string
	SessionDeadline time.Duration
	SyncMode        eventlog.SyncMode
	SegmentBytes    int64
	BlobThreshold   int
	Provider        llm.Provider
	Tools           *tools.Registry
	Clock           func() time.Time
}

// Resume takes the run lock, repairs any torn tail, folds the log, appends
// RunResumed, verifies any pending LLM request hash, and recovers in-doubt calls:
//   - Pure and Idempotent calls are re-executed with the same idempotency key.
//   - Reconcilable and AtMostOnce (or unknown) calls STOP in NeedsAttention
//     without retrying or invoking Reconcile (M4b adds Reconcile & resolve).
func Resume(ctx context.Context, cfg ResumeConfig) (res RunResult, err error) {
	if cfg.Provider == nil {
		return RunResult{}, errors.New("engine: nil provider")
	}
	if cfg.RunID == "" {
		return RunResult{}, errors.New("engine: empty run id")
	}
	if cfg.Tools == nil {
		cfg.Tools = tools.NewRegistry()
	}
	if cfg.BlobThreshold <= 0 {
		cfg.BlobThreshold = defaultBlobThreshold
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

	bs, err := blobstore.Open(blobsDir(cfg.DataDir))
	if err != nil {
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

	r := &runner{
		runID: cfg.RunID,
		cfg: Config{
			DataDir:         cfg.DataDir,
			RunID:           cfg.RunID,
			SessionDeadline: cfg.SessionDeadline,
			SyncMode:        cfg.SyncMode,
			SegmentBytes:    cfg.SegmentBytes,
			BlobThreshold:   cfg.BlobThreshold,
			Provider:        cfg.Provider,
			Tools:           cfg.Tools,
			Clock:           clock,
		},
		wal:           wal,
		bs:            bs,
		blobThreshold: cfg.BlobThreshold,
		clock:         clock,
		parentCtx:     ctx,
	}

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
	r.seq = st.LastSeq

	switch st.Status {
	case state.StatusCompleted, state.StatusFailed, state.StatusCancelled:
		return RunResult{RunID: cfg.RunID, State: st}, nil
	}

	if err := r.appendEvent(events.RunResumed, events.RunResumedPayload{
		SessionDeadlineMS: cfg.SessionDeadline.Milliseconds(),
	}, true); err != nil {
		return RunResult{}, err
	}

	// Re-check in-doubt tool calls (durable intent with no result).
	// Until M4b lands, stop on Reconcilable and AtMostOnce (and unknown) calls
	// and NEVER retry them.
	stopIDs := findNonRetryableInDoubt(st, cfg.Tools)
	if len(stopIDs) > 0 {
		return RunResult{
			RunID:        cfg.RunID,
			State:        state.MarkInDoubt(st, stopIDs),
			InDoubtCalls: stopIDs,
		}, nil
	}

	// Re-check pending LLMRequested hash before calling the provider.
	if st.PendingLLM != nil {
		req, err := r.buildLLMRequest(st)
		if err != nil {
			return RunResult{}, err
		}
		reqHash, err := llm.RequestHash(req)
		if err != nil {
			return RunResult{}, err
		}
		if reqHash != st.PendingLLM.RequestHash {
			return RunResult{RunID: cfg.RunID, State: st}, fmt.Errorf(
				"%w: step %d: recomputed %s != logged %s",
				ErrNondeterminism, st.PendingLLM.Step, reqHash, st.PendingLLM.RequestHash,
			)
		}
	}

	sessCtx := ctx
	var cancel context.CancelFunc
	if cfg.SessionDeadline > 0 {
		sessCtx, cancel = context.WithTimeout(ctx, cfg.SessionDeadline)
		defer cancel()
	}

	return r.loop(sessCtx)
}

func findNonRetryableInDoubt(st state.RunState, reg *tools.Registry) []string {
	var calls []*state.CallState
	for _, cs := range st.Calls {
		if cs.Status != state.CallIntended {
			continue
		}
		// Check both the recorded effect class on intent and the live registry
		// class; if either is non-Pure/Idempotent, fail closed and stop.
		recorded := events.NormalizeEffectClass(cs.EffectClass)
		live := reg.EffectClass(cs.ToolName)
		if !isSafeAutoRetry(recorded) || !isSafeAutoRetry(live) {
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

func isSafeAutoRetry(eff events.EffectClass) bool {
	return eff == events.EffectPure || eff == events.EffectIdempotent
}
