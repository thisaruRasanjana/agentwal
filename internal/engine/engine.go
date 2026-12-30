package engine

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/blobstore"
	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/failpoint"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/state"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

const (
	defaultBlobThreshold = 4096 // ~4 KiB per docs/ARCHITECTURE.md section 4
	defaultMaxAttempts   = 3
)

// ErrRunExists is returned by Run when the target run directory already exists.
var ErrRunExists = errors.New("engine: run already exists")

type errNeedsAttention struct {
	callIDs []string
	reason  string
}

func (e *errNeedsAttention) Error() string {
	return fmt.Sprintf("engine: needs attention on %v: %s", e.callIDs, e.reason)
}

// Config configures a run executed by the engine.
type Config struct {
	DataDir              string
	RunID                string
	Task                 string
	Agent                events.AgentConfig
	Limits               events.Limits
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

// RunResult summarizes the outcome of Run or Resume.
type RunResult struct {
	RunID        string
	State        state.RunState
	FinalText    string
	InDoubtCalls []string
}

// EngineCallID returns the deterministic engine-assigned call ID for step and position.
func EngineCallID(step, pos int) string {
	return fmt.Sprintf("s%d-c%d", step, pos)
}

// IdempotencyKey derives a stable idempotency key from (runID, engineCallID).
func IdempotencyKey(runID, callID string) string {
	sum := sha256.Sum256([]byte(runID + "\x00" + callID))
	return hex.EncodeToString(sum[:])
}

type storedAssistantPayload struct {
	Text string `json:"text,omitempty"`
}

// Run creates a new run directory, writes meta.json atomically, appends RunStarted,
// and executes the Fold -> Decide -> Effect loop until a terminal or paused state.
func Run(ctx context.Context, cfg Config) (res RunResult, err error) {
	if cfg.Provider == nil {
		return RunResult{}, errors.New("engine: nil provider")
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

	runID := cfg.RunID
	if runID == "" {
		var err error
		runID, err = newRunID()
		if err != nil {
			return RunResult{}, err
		}
	}

	cfgHash, err := events.CanonicalHash(cfg.Agent)
	if err != nil {
		return RunResult{}, err
	}

	rDir := runDir(cfg.DataDir, runID)
	// Atomically claim the run directory before touching LOCK, meta.json, or WAL.
	if err := os.MkdirAll(filepath.Dir(rDir), 0o755); err != nil {
		return RunResult{}, err
	}
	if err := os.Mkdir(rDir, 0o755); err != nil {
		if errors.Is(err, os.ErrExist) {
			return RunResult{}, fmt.Errorf("%w: %s", ErrRunExists, runID)
		}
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

	bs, err := blobstore.Open(blobsDir(cfg.DataDir))
	if err != nil {
		return RunResult{}, err
	}
	if err := writeMetaAtomic(rDir, Meta{
		RunID:      runID,
		CreatedAt:  clock().UTC(),
		ConfigHash: cfgHash,
	}); err != nil {
		return RunResult{}, err
	}

	wal, err := eventlog.Open(rDir, eventlog.Options{
		RunID:        runID,
		SyncMode:     cfg.SyncMode,
		SegmentBytes: cfg.SegmentBytes,
	})
	if err != nil {
		return RunResult{}, err
	}
	defer func() { _ = wal.Close() }()

	e := &runner{
		runID:         runID,
		cfg:           cfg,
		wal:           wal,
		bs:            bs,
		blobThreshold: cfg.BlobThreshold,
		clock:         clock,
		parentCtx:     ctx,
	}

	if err := e.appendEvent(events.RunStarted, events.RunStartedPayload{
		Task:       cfg.Task,
		Config:     cfg.Agent,
		ConfigHash: cfgHash,
		Limits:     cfg.Limits,
	}, true); err != nil {
		return RunResult{}, err
	}

	sessCtx := ctx
	var cancel context.CancelFunc
	if cfg.SessionDeadline > 0 {
		sessCtx, cancel = context.WithTimeout(ctx, cfg.SessionDeadline)
		defer cancel()
	}

	return e.loop(sessCtx)
}

type runner struct {
	runID         string
	cfg           Config
	wal           eventlog.Log
	bs            *blobstore.Store
	blobThreshold int
	clock         func() time.Time
	parentCtx     context.Context
	seq           uint64
}

func (r *runner) foldFromWAL() (state.RunState, error) {
	recs, err := r.wal.Read(1)
	if err != nil {
		return state.RunState{}, err
	}
	envs := make([]events.Envelope, 0, len(recs))
	for _, rec := range recs {
		env, err := events.Decode(rec.Payload)
		if err != nil {
			return state.RunState{}, fmt.Errorf("engine: decode seq %d: %w", rec.Seq, err)
		}
		envs = append(envs, env)
	}
	return state.Fold(envs)
}

func (r *runner) loop(ctx context.Context) (RunResult, error) {
	var finalText string
	for {
		st, err := r.foldFromWAL()
		if err != nil {
			return RunResult{}, err
		}
		r.seq = st.LastSeq

		act := state.Decide(st)
		switch act.Kind {
		case state.ActionWait:
			return RunResult{
				RunID:        r.runID,
				State:        st,
				FinalText:    finalText,
				InDoubtCalls: sortedInDoubtIDs(st),
			}, nil

		case state.ActionCallLLM:
			if err := r.doCallLLM(ctx, st); err != nil {
				return RunResult{}, err
			}

		case state.ActionRunTools:
			if err := r.doWriteIntents(act.ToolCalls); err != nil {
				return RunResult{}, err
			}

		case state.ActionExecuteTools:
			if err := r.doExecuteTools(ctx, st.Config.Tools, act.ToolCalls); err != nil {
				var naErr *errNeedsAttention
				if errors.As(err, &naErr) {
					if aerr := r.appendEvent(events.RunNeedsAttention, events.RunNeedsAttentionPayload{
						CallIDs: naErr.callIDs,
						Reason:  naErr.reason,
					}, true); aerr != nil {
						return RunResult{}, aerr
					}
					updated, ferr := r.foldFromWAL()
					if ferr != nil {
						return RunResult{}, ferr
					}
					return RunResult{
						RunID:        r.runID,
						State:        updated,
						InDoubtCalls: naErr.callIDs,
					}, nil
				}
				return RunResult{}, err
			}

		case state.ActionBudgetExceeded:
			if err := r.appendEvent(events.BudgetExceeded, events.BudgetExceededPayload{
				Kind:   act.BudgetKind,
				Limit:  act.BudgetLimit,
				Actual: act.BudgetActual,
			}, true); err != nil {
				return RunResult{}, err
			}

		case state.ActionFail:
			if err := r.appendEvent(events.RunFailed, events.RunFailedPayload{
				Reason: act.Reason,
			}, true); err != nil {
				return RunResult{}, err
			}

		case state.ActionFinish:
			if len(st.Messages) > 0 {
				last := st.Messages[len(st.Messages)-1]
				raw, err := r.resolveRef(last.ContentRef)
				if err != nil {
					return RunResult{}, err
				}
				var ap storedAssistantPayload
				if err := json.Unmarshal(raw, &ap); err == nil {
					finalText = ap.Text
				}
			}
			if err := r.appendEvent(events.RunCompleted, events.RunCompletedPayload{
				FinalText: finalText,
			}, true); err != nil {
				return RunResult{}, err
			}

		default:
			return RunResult{}, fmt.Errorf("engine: unsupported action %q", act.Kind)
		}
	}
}

func (r *runner) doCallLLM(ctx context.Context, st state.RunState) error {
	step := st.Step + 1
	if st.PendingLLM != nil {
		step = st.PendingLLM.Step
	}
	req, err := r.buildLLMRequest(st)
	if err != nil {
		return err
	}
	reqHash, err := llm.RequestHash(req)
	if err != nil {
		return err
	}
	reqRaw, err := json.Marshal(req)
	if err != nil {
		return err
	}
	reqRef, err := r.storeRef(reqRaw)
	if err != nil {
		return err
	}

	if st.PendingLLM != nil {
		if reqHash != st.PendingLLM.RequestHash {
			return fmt.Errorf("%w: step %d: recomputed %s != logged %s",
				ErrNondeterminism, step, reqHash, st.PendingLLM.RequestHash)
		}
	} else {
		if err := r.appendEvent(events.LLMRequested, events.LLMRequestedPayload{
			Step:        step,
			RequestHash: reqHash,
			RequestRef:  reqRef,
		}, true); err != nil {
			return err
		}
	}

	if r.parentCtx != nil && r.parentCtx.Err() != nil {
		return r.parentCtx.Err()
	}

	start := r.clock()
	resp, err := r.cfg.Provider.Complete(ctx, req)
	elapsed := r.clock().Sub(start).Milliseconds()

	if err != nil {
		if r.parentCtx != nil && r.parentCtx.Err() != nil {
			// Leave LLMRequested pending so Resume can handle it cleanly.
			return r.parentCtx.Err()
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return r.appendEvent(events.DeadlineExceeded, events.DeadlineExceededPayload{
				DeadlineMS: r.cfg.SessionDeadline.Milliseconds(),
			}, true)
		}
		var pe *llm.ProviderError
		if errors.As(err, &pe) {
			lat := pe.LatencyMS
			if lat == 0 {
				lat = elapsed
			}
			return r.appendEvent(events.LLMFailed, events.LLMFailedPayload{
				Step:       step,
				ErrorClass: pe.ErrorClass,
				StatusCode: pe.StatusCode,
				Attempts:   max(pe.Attempts, 1),
				LatencyMS:  lat,
				Retryable:  pe.Retryable,
				Message:    pe.Message,
			}, true)
		}
		return r.appendEvent(events.LLMFailed, events.LLMFailedPayload{
			Step:       step,
			ErrorClass: "provider_error",
			Attempts:   1,
			LatencyMS:  elapsed,
			Retryable:  false,
			Message:    err.Error(),
		}, true)
	}

	respBody, err := json.Marshal(storedAssistantPayload{Text: resp.Text})
	if err != nil {
		return err
	}
	failpoint.Hit("after_llm_response_before_append")
	respRef, err := r.storeRef(respBody)
	if err != nil {
		return err
	}

	reqCalls := make([]events.RequestedToolCall, 0, len(resp.ToolCalls))
	for pos, tc := range resp.ToolCalls {
		args := tc.Args
		if len(args) == 0 {
			args = json.RawMessage(`{}`)
		}
		argsRef, err := r.storeRef(args)
		if err != nil {
			return err
		}
		reqCalls = append(reqCalls, events.RequestedToolCall{
			CallID:         EngineCallID(step, pos),
			ProviderCallID: tc.ProviderCallID,
			Position:       pos,
			ToolName:       tc.Name,
			ArgsRef:        argsRef,
		})
	}

	lat := resp.LatencyMS
	if lat == 0 {
		lat = elapsed
	}
	attempts := resp.Attempts
	if attempts <= 0 {
		attempts = 1
	}

	return r.appendEvent(events.LLMResponded, events.LLMRespondedPayload{
		Step:         step,
		ResponseRef:  respRef,
		StopReason:   resp.StopReason,
		InputTokens:  resp.InputTokens,
		OutputTokens: resp.OutputTokens,
		CostMicros:   resp.CostMicros,
		LatencyMS:    lat,
		Attempts:     attempts,
		ToolCalls:    reqCalls,
	}, true)
}

func (r *runner) doWriteIntents(planned []state.PlannedToolCall) error {
	intents := make([]events.ToolCallIntent, 0, len(planned))
	for _, p := range planned {
		key := p.IdempotencyKey
		if key == "" {
			key = IdempotencyKey(r.runID, p.CallID)
		}
		attempt := p.Attempt
		if attempt <= 0 {
			attempt = 1
		}
		intents = append(intents, events.ToolCallIntent{
			CallID:         p.CallID,
			ProviderCallID: p.ProviderCallID,
			Step:           p.Step,
			Position:       p.Position,
			ToolName:       p.ToolName,
			ArgsRef:        p.ArgsRef,
			EffectClass:    r.cfg.Tools.EffectClass(p.ToolName),
			IdempotencyKey: key,
			Attempt:        attempt,
		})
	}
	// Single atomic CRC-framed batch record, synced before any tool executes.
	err := r.appendEvent(events.ToolCallIntended, events.ToolCallIntendedPayload{Calls: intents}, true)
	if err != nil {
		return err
	}
	failpoint.Hit("after_intent_sync")
	return nil
}

func isToolAllowed(allowed []string, name string) bool {
	for _, a := range allowed {
		if a == name {
			return true
		}
	}
	return false
}

func (r *runner) doExecuteTools(ctx context.Context, allowedTools []string, planned []state.PlannedToolCall) error {
	for _, p := range planned {
		if r.parentCtx != nil && r.parentCtx.Err() != nil {
			return r.parentCtx.Err()
		}
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return r.appendEvent(events.DeadlineExceeded, events.DeadlineExceededPayload{
				DeadlineMS: r.cfg.SessionDeadline.Milliseconds(),
			}, true)
		}

		argsRaw, err := r.resolveRef(p.ArgsRef)
		if err != nil {
			return err
		}

		var res tools.Result
		var toolTimedOut bool
		var maxAtt = defaultMaxAttempts
		var eff = effectiveEffectClass(p.EffectClass, r.cfg.Tools.EffectClass(p.ToolName))
		start := r.clock()
		if !isToolAllowed(allowedTools, p.ToolName) {
			b, _ := json.Marshal(map[string]string{"error": fmt.Sprintf("tool %q is not allowed by run config", p.ToolName)})
			res = tools.Result{Content: b, IsError: true}
		} else if tool, ok := r.cfg.Tools.Get(p.ToolName); !ok {
			b, _ := json.Marshal(map[string]string{"error": fmt.Sprintf("unknown tool %q", p.ToolName)})
			res = tools.Result{Content: b, IsError: true}
		} else {
			if ma := tool.Spec().MaxAttempts; ma > 0 {
				maxAtt = ma
			}
			tCtx := ctx
			var cancel context.CancelFunc
			if timeout := tool.Spec().Timeout; timeout > 0 {
				tCtx, cancel = context.WithTimeout(ctx, timeout)
			}
			execRes, execErr := tool.Execute(tCtx, tools.Call{
				CallID:         p.CallID,
				ProviderCallID: p.ProviderCallID,
				Name:           p.ToolName,
				Args:           argsRaw,
				IdempotencyKey: p.IdempotencyKey,
				Attempt:        p.Attempt,
			})
			toolTimedOut = cancel != nil && errors.Is(tCtx.Err(), context.DeadlineExceeded)
			if cancel != nil {
				cancel()
			}
			// Never record a cancelled/expired parent context as a tool failure.
			// However, if the tool already succeeded before returning, persist
			// the result first so we never re-run a committed effect, then
			// return the context error.
			succeeded := execErr == nil && !execRes.IsError
			if !succeeded {
				if r.parentCtx != nil && r.parentCtx.Err() != nil {
					return r.parentCtx.Err()
				}
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					return r.appendEvent(events.DeadlineExceeded, events.DeadlineExceededPayload{
						DeadlineMS: r.cfg.SessionDeadline.Milliseconds(),
					}, true)
				}
				if toolTimedOut && !isSafeAutoRetry(eff) {
					// Unknown outcome: leave ToolCallIntended pending and persist needs_attention.
					return &errNeedsAttention{
						callIDs: []string{p.CallID},
						reason:  fmt.Sprintf("tool %s timed out with unknown outcome", p.ToolName),
					}
				}
			}
			if execErr != nil {
				b, _ := json.Marshal(map[string]string{"error": execErr.Error()})
				res = tools.Result{Content: b, IsError: true}
			} else {
				res = execRes
			}
		}
		durMS := r.clock().Sub(start).Milliseconds()
		failpoint.Hit("after_tool_execute_before_result_append")

		// Retryable error policy:
		//   - Pure / Idempotent: record Retryable=true if attempts remain (state.Decide retries).
		//   - Reconcilable: ALWAYS Reconcile first — including on the final attempt.
		//   - AtMostOnce / unknown: NEVER auto-retry; persist needs_attention.
		retryable := res.IsError && res.Retryable && p.Attempt < maxAtt
		if res.IsError && res.Retryable && !isSafeAutoRetry(eff) && eff != events.EffectReconcilable {
			return &errNeedsAttention{
				callIDs: []string{p.CallID},
				reason:  fmt.Sprintf("retryable error on %s tool %s requires operator review", eff, p.ToolName),
			}
		}

		// Final attempt of a Reconcilable tool returning a retryable error:
		// Reconcile BEFORE writing a terminal ToolCallFinished so a committed
		// effect is recorded as reconciled and a failed Reconcile stays in doubt.
		if res.IsError && res.Retryable && eff == events.EffectReconcilable && p.Attempt >= maxAtt {
			cs := &state.CallState{
				CallID:         p.CallID,
				ProviderCallID: p.ProviderCallID,
				Step:           p.Step,
				Position:       p.Position,
				ToolName:       p.ToolName,
				ArgsRef:        p.ArgsRef,
				EffectClass:    eff,
				IdempotencyKey: p.IdempotencyKey,
				Attempt:        p.Attempt,
			}
			recRes, found, rerr := r.reconcileCall(ctx, cs)
			if rerr != nil {
				if r.parentCtx != nil && r.parentCtx.Err() != nil {
					return r.parentCtx.Err()
				}
				return &errNeedsAttention{
					callIDs: []string{p.CallID},
					reason:  fmt.Sprintf("reconcile failed for %s: %v", p.ToolName, rerr),
				}
			}
			if found {
				rc := recRes.Content
				if len(rc) == 0 {
					rc = json.RawMessage(`null`)
				}
				rcRef, err := r.storeRef(rc)
				if err != nil {
					return err
				}
				stStr := events.ToolStatusOK
				if recRes.IsError {
					stStr = events.ToolStatusError
				}
				if err := r.appendEvent(events.ToolCallFinished, events.ToolCallFinishedPayload{
					CallID:     p.CallID,
					Attempt:    p.Attempt,
					Status:     stStr,
					Retryable:  false,
					Reconciled: true,
					ResultRef:  rcRef,
					DurationMS: 0,
				}, true); err != nil {
					return err
				}
				if r.parentCtx != nil && r.parentCtx.Err() != nil {
					return r.parentCtx.Err()
				}
				continue
			}
			// Not found: fall through and record the terminal error (retryable=false).
		}

		content := res.Content
		if len(content) == 0 {
			content = json.RawMessage(`null`)
		}
		resRef, err := r.storeRef(content)
		if err != nil {
			return err
		}

		status := events.ToolStatusOK
		if res.IsError {
			status = events.ToolStatusError
		}
		if err := r.appendEvent(events.ToolCallFinished, events.ToolCallFinishedPayload{
			CallID:     p.CallID,
			Attempt:    p.Attempt,
			Status:     status,
			Retryable:  retryable,
			ResultRef:  resRef,
			DurationMS: durMS,
		}, true); err != nil {
			return err
		}
		if r.parentCtx != nil && r.parentCtx.Err() != nil {
			return r.parentCtx.Err()
		}

		// Reconcilable retryable error: Reconcile first before attempting a retry.
		if retryable && eff == events.EffectReconcilable {
			cs := &state.CallState{
				CallID:         p.CallID,
				ProviderCallID: p.ProviderCallID,
				Step:           p.Step,
				Position:       p.Position,
				ToolName:       p.ToolName,
				ArgsRef:        p.ArgsRef,
				EffectClass:    eff,
				IdempotencyKey: p.IdempotencyKey,
				Attempt:        p.Attempt,
			}
			recRes, found, rerr := r.reconcileCall(ctx, cs)
			if rerr != nil {
				if r.parentCtx != nil && r.parentCtx.Err() != nil {
					return r.parentCtx.Err()
				}
				return &errNeedsAttention{
					callIDs: []string{p.CallID},
					reason:  fmt.Sprintf("reconcile failed for %s: %v", p.ToolName, rerr),
				}
			}
			if found {
				rc := recRes.Content
				if len(rc) == 0 {
					rc = json.RawMessage(`null`)
				}
				rcRef, err := r.storeRef(rc)
				if err != nil {
					return err
				}
				stStr := events.ToolStatusOK
				if recRes.IsError {
					stStr = events.ToolStatusError
				}
				if err := r.appendEvent(events.ToolCallFinished, events.ToolCallFinishedPayload{
					CallID:     p.CallID,
					Attempt:    p.Attempt,
					Status:     stStr,
					Retryable:  false,
					Reconciled: true,
					ResultRef:  rcRef,
					DurationMS: 0,
				}, true); err != nil {
					return err
				}
			} else {
				if err := r.appendSingleIntent(cs, p.Attempt+1); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (r *runner) buildLLMRequest(st state.RunState) (llm.Request, error) {
	specs := r.cfg.Tools.Specs()
	llmTools := make([]llm.ToolSpec, 0, len(specs))
	for _, s := range specs {
		if !isToolAllowed(st.Config.Tools, s.Name) {
			continue
		}
		llmTools = append(llmTools, llm.ToolSpec{
			Name:        s.Name,
			Description: s.Description,
			InputSchema: s.InputSchema,
		})
	}

	msgs := make([]llm.Message, 0, len(st.Messages))
	for _, m := range st.Messages {
		lm := llm.Message{
			Role:             m.Role,
			Text:             m.Text,
			ToolCallID:       m.CallID,
			ToolName:         m.ToolName,
			IsError:          m.IsError,
			OperatorSupplied: m.OperatorSupplied,
		}
		if m.Role == "assistant" && (m.ContentRef.BlobRef != "" || len(m.ContentRef.Inline) > 0) {
			raw, err := r.resolveRef(m.ContentRef)
			if err != nil {
				return llm.Request{}, err
			}
			var ap storedAssistantPayload
			if err := json.Unmarshal(raw, &ap); err == nil {
				lm.Text = ap.Text
			}
			for _, tc := range m.ToolCalls {
				args, err := r.resolveRef(tc.ArgsRef)
				if err != nil {
					return llm.Request{}, err
				}
				lm.ToolCalls = append(lm.ToolCalls, llm.ToolCall{
					ProviderCallID: tc.ProviderCallID,
					Name:           tc.ToolName,
					Args:           args,
				})
			}
		}
		if m.Role == "tool" && !m.OperatorSupplied && (m.ContentRef.BlobRef != "" || len(m.ContentRef.Inline) > 0) {
			raw, err := r.resolveRef(m.ContentRef)
			if err != nil {
				return llm.Request{}, err
			}
			lm.Text = string(raw)
		}
		msgs = append(msgs, lm)
	}

	return llm.Request{
		Model:          st.Config.Model,
		SystemPrompt:   st.Config.SystemPrompt,
		Messages:       msgs,
		Tools:          llmTools,
		TemperatureBPS: st.Config.TemperatureBPS,
		MaxOutputToks:  st.Config.MaxOutputToks,
	}, nil
}

// storeRef keeps small JSON payloads inline and durably writes larger payloads
// to blobstore before returning the ContentRef (Invariant #3: Blob before event).
func (r *runner) storeRef(raw []byte) (events.ContentRef, error) {
	if len(raw) <= r.blobThreshold {
		cp := make(json.RawMessage, len(raw))
		copy(cp, raw)
		return events.ContentRef{Inline: cp}, nil
	}
	ref, err := r.bs.Put(raw)
	if err != nil {
		return events.ContentRef{}, err
	}
	return events.ContentRef{BlobRef: string(ref)}, nil
}

func (r *runner) resolveRef(ref events.ContentRef) ([]byte, error) {
	if ref.BlobRef != "" {
		return r.bs.Get(blobstore.Ref(ref.BlobRef))
	}
	return ref.Inline, nil
}

func (r *runner) appendEvent(typ events.Type, payload any, syncNow bool) error {
	env, err := events.NewEnvelope(r.seq+1, typ, r.clock().UTC(), payload)
	if err != nil {
		return err
	}
	raw, err := events.Encode(env)
	if err != nil {
		return err
	}
	switch typ {
	case events.ToolCallIntended:
		failpoint.SetPendingEvent("intent")
	case events.ToolCallFinished:
		failpoint.SetPendingEvent("result")
	default:
		failpoint.SetPendingEvent("")
	}
	defer failpoint.SetPendingEvent("")
	seq, err := r.wal.Append(raw)
	if err != nil {
		return err
	}
	if seq != r.seq+1 {
		return fmt.Errorf("engine: WAL assigned seq %d, expected %d", seq, r.seq+1)
	}
	if syncNow && r.cfg.SyncMode != eventlog.SyncAlways {
		if err := r.wal.Sync(); err != nil {
			return err
		}
	}
	r.seq = seq
	return nil
}

func newRunID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "run-" + hex.EncodeToString(b[:]), nil
}
