package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/state"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

type stubTool struct {
	name       string
	effect     events.EffectClass
	mu         sync.Mutex
	calls      []tools.Call
	reconciles int
}

func (s *stubTool) Spec() tools.Spec {
	return tools.Spec{Name: s.name, Description: s.name, EffectClass: s.effect}
}

func (s *stubTool) Execute(_ context.Context, call tools.Call) (tools.Result, error) {
	s.mu.Lock()
	s.calls = append(s.calls, call)
	s.mu.Unlock()
	return tools.Result{Content: json.RawMessage(`{"ok":true}`)}, nil
}

func (s *stubTool) Reconcile(_ context.Context, _ tools.Call) (tools.Result, bool, error) {
	s.mu.Lock()
	s.reconciles++
	s.mu.Unlock()
	return tools.Result{}, false, nil
}

func (s *stubTool) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

func (s *stubTool) lastCall() tools.Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[len(s.calls)-1]
}

// seedRun writes meta.json and raw events directly to simulate a crashed run.
func seedRun(t *testing.T, dataDir, runID string, cfg events.AgentConfig, envs ...events.Envelope) {
	t.Helper()
	dir := runDir(dataDir, runID)
	cfgHash, err := events.CanonicalHash(cfg)
	if err != nil {
		t.Fatalf("hash cfg: %v", err)
	}
	if err := writeMetaAtomic(dir, Meta{RunID: runID, CreatedAt: time.Now().UTC(), ConfigHash: cfgHash}); err != nil {
		t.Fatalf("write meta: %v", err)
	}
	wal, err := eventlog.Open(dir, eventlog.Options{RunID: runID, SyncMode: eventlog.SyncAlways})
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	for _, env := range envs {
		raw, err := events.Encode(env)
		if err != nil {
			_ = wal.Close()
			t.Fatalf("encode seq %d: %v", env.Seq, err)
		}
		if _, err := wal.Append(raw); err != nil {
			_ = wal.Close()
			t.Fatalf("append seq %d: %v", env.Seq, err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("close wal: %v", err)
	}
}

func mustEvent(t *testing.T, seq uint64, typ events.Type, pay any) events.Envelope {
	t.Helper()
	env, err := events.NewEnvelope(seq, typ, time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC), pay)
	if err != nil {
		t.Fatalf("envelope %s: %v", typ, err)
	}
	return env
}

func TestResumeReissuesPendingLLMWithMatchingHashAndRejectsDrift(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	runID := "run-pending-llm"
	agentCfg := events.AgentConfig{Model: "scripted-1", SystemPrompt: "be exact"}
	cfgHash, _ := events.CanonicalHash(agentCfg)

	req := llm.Request{
		Model:        agentCfg.Model,
		SystemPrompt: agentCfg.SystemPrompt,
		Messages:     []llm.Message{{Role: "user", Text: "hello"}},
		Tools:        []llm.ToolSpec{},
	}
	reqHash, err := llm.RequestHash(req)
	if err != nil {
		t.Fatalf("req hash: %v", err)
	}

	seedRun(t, dataDir, runID, agentCfg,
		mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "hello", Config: agentCfg, ConfigHash: cfgHash}),
		mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: reqHash, RequestRef: events.InlineRef(`{}`)}),
	)

	// 1. Drifted hash must fail with ErrNondeterminism and NEVER call provider.
	badProvider := llm.NewScriptedProvider(llm.Response{Text: "should not run"})
	badReg := tools.NewRegistry()
	_ = badReg.Register(&stubTool{name: "extra", effect: events.EffectPure})
	badCfg := agentCfg
	badCfg.Tools = []string{"extra"}
	dataDirDrift := filepath.Join(t.TempDir(), "data-drift")
	badCfgHash, _ := events.CanonicalHash(badCfg)
	seedRun(t, dataDirDrift, "run-drift", badCfg,
		mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "hello", Config: badCfg, ConfigHash: badCfgHash}),
		mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "deadbeef", RequestRef: events.InlineRef(`{}`)}),
	)
	if _, err := Resume(context.Background(), ResumeConfig{
		DataDir:  dataDirDrift,
		RunID:    "run-drift",
		Provider: badProvider,
		Tools:    badReg,
	}); !errors.Is(err, ErrNondeterminism) {
		t.Fatalf("drift resume err = %v, want ErrNondeterminism", err)
	}
	if len(badProvider.Requests()) != 0 {
		t.Fatalf("provider should not be called on nondeterminism")
	}

	// 2. Matching hash re-issues LLM and completes cleanly without duplicating LLMRequested.
	goodProvider := llm.NewScriptedProvider(llm.Response{Text: "recovered answer", StopReason: "end_turn"})
	res, err := Resume(context.Background(), ResumeConfig{
		DataDir:  dataDir,
		RunID:    runID,
		Provider: goodProvider,
		Tools:    tools.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("resume pending llm: %v", err)
	}
	if res.State.Status != state.StatusCompleted || res.FinalText != "recovered answer" {
		t.Fatalf("unexpected resume result: status=%q final=%q", res.State.Status, res.FinalText)
	}
	envs, err := LoadEnvelopes(dataDir, runID)
	if err != nil {
		t.Fatalf("load envelopes: %v", err)
	}
	reqCount := 0
	resumedCount := 0
	for _, env := range envs {
		if env.Type == events.LLMRequested {
			reqCount++
		}
		if env.Type == events.RunResumed {
			resumedCount++
		}
	}
	if reqCount != 1 {
		t.Fatalf("LLMRequested count = %d, want 1 (no duplicate)", reqCount)
	}
	if resumedCount != 1 {
		t.Fatalf("RunResumed count = %d, want 1", resumedCount)
	}
}

func TestResumeRetriesPureAndIdempotentWithSameIdempotencyKey(t *testing.T) {
	for _, eff := range []events.EffectClass{events.EffectPure, events.EffectIdempotent} {
		t.Run(string(eff), func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "data")
			runID := "run-retry-" + string(eff)
			tool := &stubTool{name: "work", effect: eff}
			reg := tools.NewRegistry()
			_ = reg.Register(tool)

			agentCfg := events.AgentConfig{Model: "m1", Tools: []string{"work"}}
			cfgHash, _ := events.CanonicalHash(agentCfg)
			origKey := IdempotencyKey(runID, "s1-c0")

			seedRun(t, dataDir, runID, agentCfg,
				mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "do work", Config: agentCfg, ConfigHash: cfgHash}),
				mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
				mustEvent(t, 3, events.LLMResponded, events.LLMRespondedPayload{
					Step:        1,
					ResponseRef: events.InlineRef(`{"text":"calling"}`),
					StopReason:  "tool_use",
					ToolCalls:   []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "work", ArgsRef: events.InlineRef(`{}`)}},
				}),
				mustEvent(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
					Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "work", ArgsRef: events.InlineRef(`{}`), EffectClass: eff, IdempotencyKey: origKey, Attempt: 1}},
				}),
			)

			// Also append a torn tail frame to confirm Resume repairs tail before continuing.
			segPath := filepath.Join(runDir(dataDir, runID), "segment-000001.wal")
			f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0o644)
			if err != nil {
				t.Fatalf("open seg: %v", err)
			}
			_, _ = f.Write([]byte{0x08, 0x00, 0x00, 0x00, 0xDE})
			_ = f.Close()

			p := llm.NewScriptedProvider(llm.Response{Text: "finished", StopReason: "end_turn"})
			res, err := Resume(context.Background(), ResumeConfig{
				DataDir:  dataDir,
				RunID:    runID,
				Provider: p,
				Tools:    reg,
			})
			if err != nil {
				t.Fatalf("resume %s: %v", eff, err)
			}
			if res.State.Status != state.StatusCompleted {
				t.Fatalf("status = %q, want completed", res.State.Status)
			}
			if tool.callCount() != 1 {
				t.Fatalf("tool call count = %d, want 1", tool.callCount())
			}
			if tool.lastCall().IdempotencyKey != origKey {
				t.Fatalf("idempotency key = %q, want %q", tool.lastCall().IdempotencyKey, origKey)
			}
			if _, err := VerifyRun(dataDir, runID); err != nil {
				t.Fatalf("verify after resume: %v", err)
			}
		})
	}
}

func TestResumeStopsOnAtMostOnceAndReconcilesReconcilable(t *testing.T) {
	for _, eff := range []events.EffectClass{events.EffectReconcilable, events.EffectAtMostOnce, ""} {
		name := string(eff)
		if name == "" {
			name = "undeclared"
		}
		t.Run(name, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "data")
			runID := "run-stop-" + name
			tool := &stubTool{name: "danger", effect: eff}
			reg := tools.NewRegistry()
			_ = reg.Register(tool)

			agentCfg := events.AgentConfig{Model: "m1", Tools: []string{"danger"}}
			cfgHash, _ := events.CanonicalHash(agentCfg)
			origKey := IdempotencyKey(runID, "s1-c0")

			seedRun(t, dataDir, runID, agentCfg,
				mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "risky", Config: agentCfg, ConfigHash: cfgHash}),
				mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
				mustEvent(t, 3, events.LLMResponded, events.LLMRespondedPayload{
					Step:        1,
					ResponseRef: events.InlineRef(`{"text":"calling"}`),
					StopReason:  "tool_use",
					ToolCalls:   []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "danger", ArgsRef: events.InlineRef(`{}`)}},
				}),
				mustEvent(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
					Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "danger", ArgsRef: events.InlineRef(`{}`), EffectClass: eff, IdempotencyKey: origKey, Attempt: 1}},
				}),
			)

			p := llm.NewScriptedProvider(llm.Response{Text: "after reconcile", StopReason: "end_turn"})
			res, err := Resume(context.Background(), ResumeConfig{
				DataDir:  dataDir,
				RunID:    runID,
				Provider: p,
				Tools:    reg,
			})
			if err != nil {
				t.Fatalf("resume %s: unexpected err = %v", name, err)
			}
			if eff == events.EffectReconcilable {
				// M4b: Reconcilable invokes Reconcile first; stubTool returns found=false,
				// so engine re-executes once and completes.
				if tool.reconciles != 1 || tool.callCount() != 1 || res.State.Status != state.StatusCompleted {
					t.Fatalf("reconcilable: reconciles=%d calls=%d status=%q", tool.reconciles, tool.callCount(), res.State.Status)
				}
				return
			}
			if res.State.Status != state.StatusNeedsAttention {
				t.Fatalf("status = %q, want %q", res.State.Status, state.StatusNeedsAttention)
			}
			if len(res.InDoubtCalls) != 1 || res.InDoubtCalls[0] != "s1-c0" {
				t.Fatalf("InDoubtCalls = %v, want [s1-c0]", res.InDoubtCalls)
			}
			if res.State.Calls["s1-c0"].Status != state.CallInDoubt {
				t.Fatalf("call status = %q, want in_doubt", res.State.Calls["s1-c0"].Status)
			}
			if tool.callCount() != 0 {
				t.Fatalf("%s tool MUST NOT be retried on resume (got %d calls)", name, tool.callCount())
			}
			if tool.reconciles != 0 {
				t.Fatalf("Reconcile MUST NOT run on %s (got %d calls)", name, tool.reconciles)
			}
			if len(p.Requests()) != 0 {
				t.Fatalf("provider MUST NOT be called when stopped in NeedsAttention")
			}
		})
	}
}
