package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/obs"
	"github.com/thisaruRasanjana/agentwal/internal/state"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

type flakyReconcilableTool struct {
	name          string
	mu            sync.Mutex
	execCalls     int
	reconcileErrs int
	found         bool
	reconciles    int
	execResults   []tools.Result
}

func (f *flakyReconcilableTool) Spec() tools.Spec {
	return tools.Spec{
		Name:        f.name,
		Description: f.name,
		EffectClass: events.EffectReconcilable,
		MaxAttempts: 3,
	}
}

func (f *flakyReconcilableTool) Execute(_ context.Context, _ tools.Call) (tools.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	idx := f.execCalls
	f.execCalls++
	if idx < len(f.execResults) {
		return f.execResults[idx], nil
	}
	return tools.Result{Content: json.RawMessage(`{"executed":true}`)}, nil
}

func (f *flakyReconcilableTool) Reconcile(_ context.Context, _ tools.Call) (tools.Result, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reconciles++
	if f.reconcileErrs > 0 {
		f.reconcileErrs--
		return tools.Result{}, false, errors.New("transient reconcile failure")
	}
	if f.found {
		return tools.Result{Content: json.RawMessage(`{"recovered":true}`)}, true, nil
	}
	return tools.Result{}, false, nil
}

type retryableStubTool struct {
	name     string
	effect   events.EffectClass
	maxAtt   int
	mu       sync.Mutex
	attempts []int
	keys     []string
	failN    int
}

func (r *retryableStubTool) Spec() tools.Spec {
	return tools.Spec{
		Name:        r.name,
		Description: r.name,
		EffectClass: r.effect,
		MaxAttempts: r.maxAtt,
	}
}

func (r *retryableStubTool) Execute(_ context.Context, call tools.Call) (tools.Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.attempts = append(r.attempts, call.Attempt)
	r.keys = append(r.keys, call.IdempotencyKey)
	if len(r.attempts) <= r.failN {
		return tools.Result{
			Content:   json.RawMessage(`{"error":"temporary"}`),
			IsError:   true,
			Retryable: true,
		}, nil
	}
	return tools.Result{Content: json.RawMessage(`{"ok":true}`)}, nil
}

func TestLedgerAppendCrashRecoveryReconcilesWithoutDuplicating(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	ledgerPath := filepath.Join(t.TempDir(), "effects.ledger")
	runID := "run-ledger-recover"

	ledgerTool := tools.NewLedgerAppendTool(ledgerPath)
	reg := tools.NewRegistry()
	_ = reg.Register(ledgerTool)

	agentCfg := events.AgentConfig{Model: "m1", Tools: []string{"ledger_append"}}
	cfgHash, _ := events.CanonicalHash(agentCfg)
	key := IdempotencyKey(runID, "s1-c0")

	// Simulate: effect ALREADY committed to ledger, then crashed before ToolCallFinished.
	if _, err := ledgerTool.Execute(context.Background(), tools.Call{
		CallID:         "s1-c0",
		Name:           "ledger_append",
		Args:           json.RawMessage(`{"entry":"pay-100"}`),
		IdempotencyKey: key,
		Attempt:        1,
	}); err != nil {
		t.Fatalf("pre-commit ledger: %v", err)
	}

	seedRun(t, dataDir, runID, agentCfg,
		mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "append", Config: agentCfg, ConfigHash: cfgHash}),
		mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
		mustEvent(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:        1,
			ResponseRef: events.InlineRef(`{"text":"append"}`),
			StopReason:  "tool_use",
			ToolCalls:   []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "ledger_append", ArgsRef: events.InlineRef(`{"entry":"pay-100"}`)}},
		}),
		mustEvent(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "ledger_append", ArgsRef: events.InlineRef(`{"entry":"pay-100"}`), EffectClass: events.EffectReconcilable, IdempotencyKey: key, Attempt: 1}},
		}),
	)

	res, err := Resume(context.Background(), ResumeConfig{
		DataDir:  dataDir,
		RunID:    runID,
		Provider: llm.NewScriptedProvider(llm.Response{Text: "done", StopReason: "end_turn"}),
		Tools:    reg,
	})
	if err != nil || res.State.Status != state.StatusCompleted {
		t.Fatalf("resume failed: res=%+v err=%v", res, err)
	}
	if !res.State.Calls["s1-c0"].Reconciled {
		t.Fatalf("expected s1-c0 to be marked reconciled=true")
	}

	raw, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatalf("read ledger: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("ledger has %d lines, want exactly 1:\n%s", len(lines), raw)
	}
}

func TestNeedsAttentionPersistedVisibleInInspectAndReconcileRetriedOnResume(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	runID := "run-persist-attn"

	recTool := &flakyReconcilableTool{name: "rec_op", reconcileErrs: 10, found: true}
	amoTool := &stubTool{name: "amo_op", effect: events.EffectAtMostOnce}
	reg := tools.NewRegistry()
	_ = reg.Register(recTool)
	_ = reg.Register(amoTool)

	agentCfg := events.AgentConfig{Model: "m1", Tools: []string{"rec_op", "amo_op"}}
	cfgHash, _ := events.CanonicalHash(agentCfg)

	seedRun(t, dataDir, runID, agentCfg,
		mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "both", Config: agentCfg, ConfigHash: cfgHash}),
		mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
		mustEvent(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:        1,
			ResponseRef: events.InlineRef(`{"text":"both"}`),
			StopReason:  "tool_use",
			ToolCalls: []events.RequestedToolCall{
				{CallID: "s1-c0", Position: 0, ToolName: "rec_op", ArgsRef: events.InlineRef(`{}`)},
				{CallID: "s1-c1", Position: 1, ToolName: "amo_op", ArgsRef: events.InlineRef(`{}`)},
			},
		}),
		mustEvent(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{
				{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "rec_op", ArgsRef: events.InlineRef(`{}`), EffectClass: events.EffectReconcilable, IdempotencyKey: IdempotencyKey(runID, "s1-c0"), Attempt: 1},
				{CallID: "s1-c1", Step: 1, Position: 1, ToolName: "amo_op", ArgsRef: events.InlineRef(`{}`), EffectClass: events.EffectAtMostOnce, IdempotencyKey: IdempotencyKey(runID, "s1-c1"), Attempt: 1},
			},
		}),
	)

	noSleep := func(context.Context, time.Duration) error { return nil }
	res1, err := Resume(context.Background(), ResumeConfig{
		DataDir:              dataDir,
		RunID:                runID,
		Provider:             llm.NewScriptedProvider(),
		Tools:                reg,
		MaxReconcileAttempts: 2,
		Sleep:                noSleep,
	})
	if err != nil {
		t.Fatalf("resume 1 err = %v", err)
	}
	if res1.State.Status != state.StatusNeedsAttention {
		t.Fatalf("status = %q, want needs_attention", res1.State.Status)
	}
	// Must report ALL unresolved call IDs (both rec_op and amo_op).
	if len(res1.InDoubtCalls) != 2 || res1.InDoubtCalls[0] != "s1-c0" || res1.InDoubtCalls[1] != "s1-c1" {
		t.Fatalf("InDoubtCalls = %v, want [s1-c0 s1-c1]", res1.InDoubtCalls)
	}
	if recTool.execCalls != 0 || amoTool.callCount() != 0 {
		t.Fatalf("MUST NOT fall through to Execute: rec=%d amo=%d", recTool.execCalls, amoTool.callCount())
	}

	// Simulate restart: LoadEnvelopes + Fold + obs.BuildTimeline MUST show needs_attention.
	envs, err := LoadEnvelopes(dataDir, runID)
	if err != nil {
		t.Fatalf("load envelopes: %v", err)
	}
	folded, err := state.Fold(envs)
	if err != nil {
		t.Fatalf("fold after restart: %v", err)
	}
	if folded.Status != state.StatusNeedsAttention {
		t.Fatalf("persisted status after restart = %q, want needs_attention", folded.Status)
	}
	tl, err := obs.BuildTimeline(envs)
	if err != nil {
		t.Fatalf("timeline: %v", err)
	}
	if !strings.Contains(obs.FormatTimeline(tl), "run_needs_attention") {
		t.Fatalf("inspect output missing run_needs_attention:\n%s", obs.FormatTimeline(tl))
	}

	// Second Resume: rec_op's Reconcile NOW succeeds on persisted CallInDoubt call!
	// amo_op stays unresolved and is still reported in InDoubtCalls.
	recTool.mu.Lock()
	recTool.reconcileErrs = 0
	recTool.mu.Unlock()

	res2, err := Resume(context.Background(), ResumeConfig{
		DataDir:              dataDir,
		RunID:                runID,
		Provider:             llm.NewScriptedProvider(),
		Tools:                reg,
		MaxReconcileAttempts: 2,
		Sleep:                noSleep,
	})
	if err != nil {
		t.Fatalf("resume 2 err = %v", err)
	}
	if !res2.State.Calls["s1-c0"].Reconciled {
		t.Fatalf("expected persisted in-doubt rec_op to be reconciled on second Resume")
	}
	if res2.State.Status != state.StatusNeedsAttention {
		t.Fatalf("status must remain needs_attention while amo_op is in doubt, got %q", res2.State.Status)
	}
	if len(res2.InDoubtCalls) != 1 || res2.InDoubtCalls[0] != "s1-c1" {
		t.Fatalf("InDoubtCalls after s1-c0 reconciled = %v, want [s1-c1]", res2.InDoubtCalls)
	}

	// Resolve amo_op as succeeded -> run resumes and completes cleanly!
	rres, err := Resolve(ResolveConfig{
		DataDir:    dataDir,
		RunID:      runID,
		CallID:     "s1-c1",
		Decision:   events.ResolveSucceeded,
		ResultText: "confirmed by operator",
	})
	if err != nil || rres.State.Status != state.StatusRunning {
		t.Fatalf("resolve s1-c1 failed: res=%+v err=%v", rres, err)
	}

	res3, err := Resume(context.Background(), ResumeConfig{
		DataDir:  dataDir,
		RunID:    runID,
		Provider: llm.NewScriptedProvider(llm.Response{Text: "all resolved", StopReason: "end_turn"}),
		Tools:    reg,
	})
	if err != nil || res3.State.Status != state.StatusCompleted {
		t.Fatalf("resume 3 failed: res=%+v err=%v", res3, err)
	}
}

func TestAutoRetryOnlyPureIdempotentAndReconcileFirstForReconcilable(t *testing.T) {
	t.Run("pure_auto_retries_then_succeeds", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		rt := &retryableStubTool{name: "flaky_pure", effect: events.EffectPure, maxAtt: 3, failN: 2}
		reg := tools.NewRegistry()
		_ = reg.Register(rt)

		res, err := Run(context.Background(), Config{
			DataDir: dataDir,
			Task:    "retry pure",
			Agent:   events.AgentConfig{Model: "m1", Tools: []string{"flaky_pure"}},
			Provider: llm.NewScriptedProvider(
				llm.Response{Text: "call", StopReason: "tool_use", ToolCalls: []llm.ToolCall{{Name: "flaky_pure", Args: json.RawMessage(`{}`)}}},
				llm.Response{Text: "done", StopReason: "end_turn"},
			),
			Tools: reg,
		})
		if err != nil || res.State.Status != state.StatusCompleted {
			t.Fatalf("run pure retry failed: res=%+v err=%v", res, err)
		}
		if len(rt.attempts) != 3 || rt.attempts[0] != 1 || rt.attempts[1] != 2 || rt.attempts[2] != 3 {
			t.Fatalf("attempts = %v, want [1 2 3]", rt.attempts)
		}
		if rt.keys[0] != rt.keys[1] || rt.keys[1] != rt.keys[2] {
			t.Fatalf("idempotency keys drifted across retries: %v", rt.keys)
		}
	})

	t.Run("reconcilable_retryable_error_reconciles_first", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		ft := &flakyReconcilableTool{
			name:  "rec_retry",
			found: true,
			execResults: []tools.Result{
				{Content: json.RawMessage(`{"error":"timeout"}`), IsError: true, Retryable: true},
			},
		}
		reg := tools.NewRegistry()
		_ = reg.Register(ft)

		res, err := Run(context.Background(), Config{
			DataDir: dataDir,
			Task:    "reconcile before retry",
			Agent:   events.AgentConfig{Model: "m1", Tools: []string{"rec_retry"}},
			Provider: llm.NewScriptedProvider(
				llm.Response{Text: "call", StopReason: "tool_use", ToolCalls: []llm.ToolCall{{Name: "rec_retry", Args: json.RawMessage(`{}`)}}},
				llm.Response{Text: "done", StopReason: "end_turn"},
			),
			Tools: reg,
		})
		if err != nil || res.State.Status != state.StatusCompleted {
			t.Fatalf("run reconcilable retry failed: res=%+v err=%v", res, err)
		}
		if ft.execCalls != 1 || ft.reconciles != 1 || !res.State.Calls["s1-c0"].Reconciled {
			t.Fatalf("expected 1 execute + 1 reconcile -> reconciled=true, got exec=%d rec=%d reconciled=%v",
				ft.execCalls, ft.reconciles, res.State.Calls["s1-c0"].Reconciled)
		}
	})

	t.Run("at_most_once_retryable_error_goes_to_needs_attention", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		rt := &retryableStubTool{name: "amo_retry", effect: events.EffectAtMostOnce, maxAtt: 3, failN: 1}
		reg := tools.NewRegistry()
		_ = reg.Register(rt)

		res, err := Run(context.Background(), Config{
			DataDir: dataDir,
			Task:    "no auto retry amo",
			Agent:   events.AgentConfig{Model: "m1", Tools: []string{"amo_retry"}},
			Provider: llm.NewScriptedProvider(
				llm.Response{Text: "call", StopReason: "tool_use", ToolCalls: []llm.ToolCall{{Name: "amo_retry", Args: json.RawMessage(`{}`)}}},
				llm.Response{Text: "must not reach"},
			),
			Tools: reg,
		})
		if err != nil {
			t.Fatalf("run err = %v", err)
		}
		if res.State.Status != state.StatusNeedsAttention {
			t.Fatalf("status = %q, want needs_attention", res.State.Status)
		}
		if len(rt.attempts) != 1 {
			t.Fatalf("at_most_once MUST NOT auto-retry, got %d attempts", len(rt.attempts))
		}
	})
}

func TestResolveValidation(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	runID := "run-resolve-val"
	agentCfg := events.AgentConfig{Model: "m1", Tools: []string{"a"}}
	cfgHash, _ := events.CanonicalHash(agentCfg)

	seedRun(t, dataDir, runID, agentCfg,
		mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "t", Config: agentCfg, ConfigHash: cfgHash}),
		mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
		mustEvent(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:        1,
			ResponseRef: events.InlineRef(`{"text":"a"}`),
			StopReason:  "tool_use",
			ToolCalls:   []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "a", ArgsRef: events.InlineRef(`{}`)}},
		}),
		mustEvent(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "a", EffectClass: events.EffectAtMostOnce, IdempotencyKey: "k0", Attempt: 1}},
		}),
		mustEvent(t, 5, events.RunNeedsAttention, events.RunNeedsAttentionPayload{CallIDs: []string{"s1-c0"}, Reason: "unknown"}),
	)

	if _, err := Resolve(ResolveConfig{DataDir: dataDir, RunID: runID, CallID: "s1-c0", Decision: events.ResolveSucceeded}); err == nil {
		t.Fatalf("expected error when succeeded missing ResultText")
	}
	if _, err := Resolve(ResolveConfig{DataDir: dataDir, RunID: runID, CallID: "s1-c0", Decision: events.ResolveFailed}); err == nil {
		t.Fatalf("expected error when failed missing ErrorMessage")
	}
}

func TestResumeLeavesNeedsAttentionForSingleInDoubtReconcilableAndCompletes(t *testing.T) {
	for _, found := range []bool{true, false} {
		name := "not_found_reexec"
		if found {
			name = "found_reconciled"
		}
		t.Run(name, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "data")
			runID := "run-rec-only-" + name
			recTool := &flakyReconcilableTool{name: "rec_only", reconcileErrs: 0, found: found}
			reg := tools.NewRegistry()
			_ = reg.Register(recTool)

			agentCfg := events.AgentConfig{Model: "m1", Tools: []string{"rec_only"}}
			cfgHash, _ := events.CanonicalHash(agentCfg)
			seedRun(t, dataDir, runID, agentCfg,
				mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "single rec", Config: agentCfg, ConfigHash: cfgHash}),
				mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
				mustEvent(t, 3, events.LLMResponded, events.LLMRespondedPayload{
					Step:        1,
					ResponseRef: events.InlineRef(`{"text":"call rec"}`),
					StopReason:  "tool_use",
					ToolCalls:   []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "rec_only", ArgsRef: events.InlineRef(`{}`)}},
				}),
				mustEvent(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
					Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "rec_only", ArgsRef: events.InlineRef(`{}`), EffectClass: events.EffectReconcilable, IdempotencyKey: IdempotencyKey(runID, "s1-c0"), Attempt: 1}},
				}),
				mustEvent(t, 5, events.RunNeedsAttention, events.RunNeedsAttentionPayload{
					CallIDs: []string{"s1-c0"},
					Reason:  "previous reconcile failed",
				}),
			)

			res, err := Resume(context.Background(), ResumeConfig{
				DataDir:  dataDir,
				RunID:    runID,
				Provider: llm.NewScriptedProvider(llm.Response{Text: "all done", StopReason: "end_turn"}),
				Tools:    reg,
			})
			if err != nil {
				t.Fatalf("resume err = %v", err)
			}
			if res.State.Status != state.StatusCompleted || res.FinalText != "all done" {
				t.Fatalf("status=%q final=%q, want completed/'all done'", res.State.Status, res.FinalText)
			}
			if found {
				if !res.State.Calls["s1-c0"].Reconciled || recTool.execCalls != 0 {
					t.Fatalf("expected reconciled=true and 0 execs, got reconciled=%v execs=%d", res.State.Calls["s1-c0"].Reconciled, recTool.execCalls)
				}
			} else {
				if recTool.reconciles != 1 || recTool.execCalls != 1 {
					t.Fatalf("expected 1 reconcile + 1 exec, got reconciles=%d execs=%d", recTool.reconciles, recTool.execCalls)
				}
			}

			// Replaying the log must yield the exact same Completed status.
			envs, err := LoadEnvelopes(dataDir, runID)
			if err != nil {
				t.Fatalf("load envelopes: %v", err)
			}
			replayed, err := state.Fold(envs)
			if err != nil {
				t.Fatalf("replay fold: %v", err)
			}
			if replayed.Status != state.StatusCompleted {
				t.Fatalf("replayed status = %q, want completed", replayed.Status)
			}
		})
	}
}

func TestReconcilableRetryableErrorOnFinalAttemptStillReconciles(t *testing.T) {
	noSleep := func(context.Context, time.Duration) error { return nil }
	finalErr := tools.Result{Content: json.RawMessage(`{"error":"final-attempt-timeout"}`), IsError: true, Retryable: true}

	t.Run("found_records_reconciled_result", func(t *testing.T) {
		ft := &flakyReconcilableTool{
			name:        "rec_final",
			found:       true,
			execResults: []tools.Result{finalErr},
		}
		// Force MaxAttempts: 1 via a wrapper so attempt 1 is the final attempt.
		tool := &maxAttemptWrapper{Tool: ft, Reconciler: ft, maxAtt: 1}
		reg := tools.NewRegistry()
		_ = reg.Register(tool)

		res, err := Run(context.Background(), Config{
			DataDir: filepath.Join(t.TempDir(), "data"),
			Task:    "final attempt found",
			Agent:   events.AgentConfig{Model: "m1", Tools: []string{"rec_final"}},
			Provider: llm.NewScriptedProvider(
				llm.Response{Text: "call", StopReason: "tool_use", ToolCalls: []llm.ToolCall{{Name: "rec_final", Args: json.RawMessage(`{}`)}}},
				llm.Response{Text: "done", StopReason: "end_turn"},
			),
			Tools: reg,
			Sleep: noSleep,
		})
		if err != nil || res.State.Status != state.StatusCompleted {
			t.Fatalf("got status=%q err=%v, want completed", res.State.Status, err)
		}
		cs := res.State.Calls["s1-c0"]
		if ft.reconciles != 1 || !cs.Reconciled || cs.ResultStatus != events.ToolStatusOK {
			t.Fatalf("expected reconciled ok result, got reconciles=%d cs=%+v", ft.reconciles, cs)
		}
	})

	t.Run("not_found_records_error", func(t *testing.T) {
		ft := &flakyReconcilableTool{
			name:        "rec_final",
			found:       false,
			execResults: []tools.Result{finalErr},
		}
		tool := &maxAttemptWrapper{Tool: ft, Reconciler: ft, maxAtt: 1}
		reg := tools.NewRegistry()
		_ = reg.Register(tool)

		res, err := Run(context.Background(), Config{
			DataDir: filepath.Join(t.TempDir(), "data"),
			Task:    "final attempt not found",
			Agent:   events.AgentConfig{Model: "m1", Tools: []string{"rec_final"}},
			Provider: llm.NewScriptedProvider(
				llm.Response{Text: "call", StopReason: "tool_use", ToolCalls: []llm.ToolCall{{Name: "rec_final", Args: json.RawMessage(`{}`)}}},
				llm.Response{Text: "done after err", StopReason: "end_turn"},
			),
			Tools: reg,
			Sleep: noSleep,
		})
		if err != nil || res.State.Status != state.StatusCompleted {
			t.Fatalf("got status=%q err=%v, want completed", res.State.Status, err)
		}
		cs := res.State.Calls["s1-c0"]
		if ft.reconciles != 1 || cs.ResultStatus != events.ToolStatusError || cs.Retryable || cs.Reconciled {
			t.Fatalf("expected terminal error after not-found reconcile, got reconciles=%d cs=%+v", ft.reconciles, cs)
		}
	})

	t.Run("reconcile_error_needs_attention", func(t *testing.T) {
		ft := &flakyReconcilableTool{
			name:          "rec_final",
			reconcileErrs: 10,
			execResults:   []tools.Result{finalErr},
		}
		tool := &maxAttemptWrapper{Tool: ft, Reconciler: ft, maxAtt: 1}
		reg := tools.NewRegistry()
		_ = reg.Register(tool)

		dataDir := filepath.Join(t.TempDir(), "data")
		res, err := Run(context.Background(), Config{
			DataDir:              dataDir,
			Task:                 "final attempt reconcile err",
			Agent:                events.AgentConfig{Model: "m1", Tools: []string{"rec_final"}},
			MaxReconcileAttempts: 2,
			Sleep:                noSleep,
			Provider: llm.NewScriptedProvider(
				llm.Response{Text: "call", StopReason: "tool_use", ToolCalls: []llm.ToolCall{{Name: "rec_final", Args: json.RawMessage(`{}`)}}},
				llm.Response{Text: "must not reach"},
			),
			Tools: reg,
		})
		if err != nil {
			t.Fatalf("run err = %v", err)
		}
		if res.State.Status != state.StatusNeedsAttention {
			t.Fatalf("status = %q, want needs_attention", res.State.Status)
		}
		if ft.execCalls != 1 || ft.reconciles != 2 {
			t.Fatalf("expected 1 exec + 2 reconcile attempts, got exec=%d rec=%d", ft.execCalls, ft.reconciles)
		}
		envs, lerr := LoadEnvelopes(dataDir, res.RunID)
		if lerr != nil {
			t.Fatalf("load envelopes: %v", lerr)
		}
		for _, env := range envs {
			if env.Type == events.ToolCallFinished {
				t.Fatalf("ToolCallFinished must NOT be recorded when final-attempt reconcile fails")
			}
		}
	})
}

type maxAttemptWrapper struct {
	tools.Tool
	tools.Reconciler
	maxAtt int
}

func (w *maxAttemptWrapper) Spec() tools.Spec {
	s := w.Tool.Spec()
	s.MaxAttempts = w.maxAtt
	return s
}
