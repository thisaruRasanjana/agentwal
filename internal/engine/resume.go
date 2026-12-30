package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/blobstore"
	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/failpoint"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/state"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

// ErrNondeterminism is returned on resume when the recomputed LLM request hash
// does not match the hash recorded in the pending LLMRequested event.
var ErrNondeterminism = errors.New("engine: nondeterministic request hash mismatch")

// ErrNoRunStarted is returned by Resume and Resolve when a run directory is
// missing, empty, or does not start with a run_started event.
var ErrNoRunStarted = errors.New("engine: log has no run_started event")

const defaultMaxReconcileAttempts = 3

// ResumeConfig configures Resume for an existing run.
type ResumeConfig struct {
	DataDir              string
	RunID                string
	SessionDeadline      time.Duration
	SyncMode             eventlog.SyncMode
	SegmentBytes         int64
	BlobThreshold        int
	MaxReconcileAttempts int
	Sleep                func(ctx context.Context, d time.Duration) error
	Provider             llm.Provider
	Tools                *tools.Registry
	Clock                func() time.Time
}

// Resume takes the run lock, repairs any torn tail, folds the log, appends
// RunResumed, verifies any pending LLM request hash, and recovers in-doubt calls:
//   - Pure and Idempotent calls are re-executed with the same idempotency key.
//   - Reconcilable calls (including persisted CallInDoubt and retryable
//     CallFinished calls) invoke Reconcile with backoff; never falls through
//     to Execute on error.
//   - AtMostOnce / unknown / failed-Reconcile calls are persisted via
//     RunNeedsAttention with ALL unresolved call IDs reported.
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
	if cfg.MaxReconcileAttempts <= 0 {
		cfg.MaxReconcileAttempts = defaultMaxReconcileAttempts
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
			DataDir:              cfg.DataDir,
			RunID:                cfg.RunID,
			SessionDeadline:      cfg.SessionDeadline,
			SyncMode:             cfg.SyncMode,
			SegmentBytes:         cfg.SegmentBytes,
			BlobThreshold:        cfg.BlobThreshold,
			MaxReconcileAttempts: cfg.MaxReconcileAttempts,
			Sleep:                cfg.Sleep,
			Provider:             cfg.Provider,
			Tools:                cfg.Tools,
			Clock:                clock,
		},
		wal:           wal,
		bs:            bs,
		blobThreshold: cfg.BlobThreshold,
		clock:         clock,
		parentCtx:     ctx,
	}

	st, err := r.foldFromWAL()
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
	failpoint.Hit("after_run_resumed_before_recover")

	sessCtx := ctx
	var cancel context.CancelFunc
	if cfg.SessionDeadline > 0 {
		sessCtx, cancel = context.WithTimeout(ctx, cfg.SessionDeadline)
		defer cancel()
	}

	st, err = r.foldFromWAL()
	if err != nil {
		return RunResult{}, err
	}

	// Recover all in-doubt calls (including persisted CallInDoubt Reconcilable calls).
	stillInDoubt, err := r.recoverInDoubt(sessCtx, st)
	if err != nil {
		return RunResult{}, err
	}
	if len(stillInDoubt) > 0 {
		failpoint.Hit("before_needs_attention_append")
		if err := r.appendEvent(events.RunNeedsAttention, events.RunNeedsAttentionPayload{
			CallIDs: stillInDoubt,
			Reason:  "unresolved in-doubt tool call(s)",
		}, true); err != nil {
			return RunResult{}, err
		}
		failpoint.Hit("after_needs_attention_append_before_return")
		updated, err := r.foldFromWAL()
		if err != nil {
			return RunResult{}, err
		}
		return RunResult{
			RunID:        cfg.RunID,
			State:        updated,
			InDoubtCalls: stillInDoubt,
		}, nil
	}

	st, err = r.foldFromWAL()
	if err != nil {
		return RunResult{}, err
	}

	// If every CallInDoubt call just reconciled or resolved cleanly, flip back to Running
	// by continuing via loop (note: if Status is still NeedsAttention because an earlier
	// RunNeedsAttention had all calls resolved via Reconcile, mark state clear via ToolCallFinished!).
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

	return r.loop(sessCtx)
}

func (r *runner) recoverInDoubt(ctx context.Context, st state.RunState) ([]string, error) {
	var candidates []*state.CallState
	for _, cs := range st.Calls {
		switch cs.Status {
		case state.CallIntended, state.CallInDoubt:
			candidates = append(candidates, cs)
		case state.CallFinished:
			if cs.Retryable && effectiveEffectClass(cs.EffectClass, r.cfg.Tools.EffectClass(cs.ToolName)) == events.EffectReconcilable {
				candidates = append(candidates, cs)
			}
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Step != candidates[j].Step {
			return candidates[i].Step < candidates[j].Step
		}
		if candidates[i].Position != candidates[j].Position {
			return candidates[i].Position < candidates[j].Position
		}
		return candidates[i].CallID < candidates[j].CallID
	})

	var stillInDoubt []string
	for _, cs := range candidates {
		eff := effectiveEffectClass(cs.EffectClass, r.cfg.Tools.EffectClass(cs.ToolName))
		switch eff {
		case events.EffectPure, events.EffectIdempotent:
			// Safe to re-run inside r.loop with the same idempotency key.
			if cs.Status == state.CallInDoubt {
				if err := r.appendSingleIntent(cs, max(cs.Attempt, 1)); err != nil {
					return nil, err
				}
			}
		case events.EffectReconcilable:
			res, found, err := r.reconcileCall(ctx, cs)
			if err != nil {
				if r.parentCtx != nil && r.parentCtx.Err() != nil {
					return nil, r.parentCtx.Err()
				}
				stillInDoubt = append(stillInDoubt, cs.CallID)
				continue
			}
			if found {
				content := res.Content
				if len(content) == 0 {
					content = json.RawMessage(`null`)
				}
				resRef, err := r.storeRef(content)
				if err != nil {
					return nil, err
				}
				failpoint.Hit("after_reconcile_before_result_append")
				status := events.ToolStatusOK
				if res.IsError {
					status = events.ToolStatusError
				}
				if err := r.appendEvent(events.ToolCallFinished, events.ToolCallFinishedPayload{
					CallID:     cs.CallID,
					Attempt:    max(cs.Attempt, 1),
					Status:     status,
					Retryable:  false,
					Reconciled: true,
					ResultRef:  resRef,
					DurationMS: 0,
				}, true); err != nil {
					return nil, err
				}
				continue
			}
			// Not found: safe to execute / retry with same idempotency key.
			if cs.Status == state.CallFinished && cs.Retryable {
				if err := r.appendSingleIntent(cs, cs.Attempt+1); err != nil {
					return nil, err
				}
			} else if cs.Status == state.CallInDoubt {
				if err := r.appendSingleIntent(cs, max(cs.Attempt, 1)); err != nil {
					return nil, err
				}
			}
		default:
			// AtMostOnce or unknown: NEVER retry automatically.
			stillInDoubt = append(stillInDoubt, cs.CallID)
		}
	}
	return stillInDoubt, nil
}

func (r *runner) reconcileCall(ctx context.Context, cs *state.CallState) (tools.Result, bool, error) {
	tool, ok := r.cfg.Tools.Get(cs.ToolName)
	if !ok {
		return tools.Result{}, false, fmt.Errorf("engine: unknown reconcilable tool %q", cs.ToolName)
	}
	rec, ok := tool.(tools.Reconciler)
	if !ok {
		return tools.Result{}, false, fmt.Errorf("engine: tool %q does not implement Reconciler", cs.ToolName)
	}
	argsRaw, err := r.resolveRef(cs.ArgsRef)
	if err != nil {
		return tools.Result{}, false, err
	}
	call := tools.Call{
		CallID:         cs.CallID,
		ProviderCallID: cs.ProviderCallID,
		Name:           cs.ToolName,
		Args:           argsRaw,
		IdempotencyKey: cs.IdempotencyKey,
		Attempt:        max(cs.Attempt, 1),
	}

	maxAtt := r.cfg.MaxReconcileAttempts
	if maxAtt <= 0 {
		maxAtt = defaultMaxReconcileAttempts
	}
	sleepFn := r.cfg.Sleep
	if sleepFn == nil {
		sleepFn = defaultSleep
	}

	var lastErr error
	for att := 1; att <= maxAtt; att++ {
		if r.parentCtx != nil && r.parentCtx.Err() != nil {
			return tools.Result{}, false, r.parentCtx.Err()
		}
		res, found, err := rec.Reconcile(ctx, call)
		if err == nil {
			return res, found, nil
		}
		if r.parentCtx != nil && r.parentCtx.Err() != nil {
			return tools.Result{}, false, r.parentCtx.Err()
		}
		lastErr = err
		if att < maxAtt {
			delay := min(10*time.Millisecond<<uint(att-1), time.Second)
			if serr := sleepFn(ctx, delay); serr != nil {
				return tools.Result{}, false, serr
			}
		}
	}
	return tools.Result{}, false, lastErr
}

func (r *runner) appendSingleIntent(cs *state.CallState, attempt int) error {
	return r.appendEvent(events.ToolCallIntended, events.ToolCallIntendedPayload{
		Calls: []events.ToolCallIntent{{
			CallID:         cs.CallID,
			ProviderCallID: cs.ProviderCallID,
			Step:           cs.Step,
			Position:       cs.Position,
			ToolName:       cs.ToolName,
			ArgsRef:        cs.ArgsRef,
			EffectClass:    effectiveEffectClass(cs.EffectClass, r.cfg.Tools.EffectClass(cs.ToolName)),
			IdempotencyKey: cs.IdempotencyKey,
			Attempt:        attempt,
		}},
	}, true)
}

func defaultSleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// effectiveEffectClass picks the stricter (more conservative) class between
// the recorded intent class and the live registry class.
func effectiveEffectClass(recorded, live events.EffectClass) events.EffectClass {
	rank := func(c events.EffectClass) int {
		switch events.NormalizeEffectClass(c) {
		case events.EffectPure:
			return 0
		case events.EffectIdempotent:
			return 1
		case events.EffectReconcilable:
			return 2
		default:
			return 3
		}
	}
	rc := events.NormalizeEffectClass(recorded)
	lc := events.NormalizeEffectClass(live)
	if rank(lc) > rank(rc) {
		return lc
	}
	return rc
}

func isSafeAutoRetry(eff events.EffectClass) bool {
	return eff == events.EffectPure || eff == events.EffectIdempotent
}
