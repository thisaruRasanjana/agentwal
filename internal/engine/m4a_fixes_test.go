package engine

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/state"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

type blockingTool struct {
	name    string
	effect  events.EffectClass
	timeout time.Duration
	calls   atomic.Int32
	swallow bool // if true, returns Result{IsError:true} with nil error when ctx expires
	started chan struct{}
}

func (b *blockingTool) Spec() tools.Spec {
	return tools.Spec{
		Name:        b.name,
		Description: b.name,
		EffectClass: b.effect,
		Timeout:     b.timeout,
	}
}

func (b *blockingTool) Execute(ctx context.Context, _ tools.Call) (tools.Result, error) {
	b.calls.Add(1)
	if b.started != nil {
		select {
		case <-b.started:
		default:
			close(b.started)
		}
	}
	<-ctx.Done()
	if b.swallow {
		return tools.Result{Content: json.RawMessage(`{"error":"timed out"}`), IsError: true}, nil
	}
	return tools.Result{}, ctx.Err()
}

func TestParentContextCancelAndDeadlineLeaveLLMAndToolPending(t *testing.T) {
	t.Run("llm_parent_cancel", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		runID := "run-cancel-llm"
		ctx, cancel := context.WithCancel(context.Background())

		p := llm.NewFuncProvider(func(pctx context.Context, _ llm.Request) (llm.Response, error) {
			cancel()
			<-pctx.Done()
			return llm.Response{}, pctx.Err()
		})

		_, err := Run(ctx, Config{
			DataDir:  dataDir,
			RunID:    runID,
			Task:     "cancel during llm",
			Agent:    events.AgentConfig{Model: "m1"},
			Provider: p,
			Tools:    tools.NewRegistry(),
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}

		envs, lerr := LoadEnvelopes(dataDir, runID)
		if lerr != nil {
			t.Fatalf("load envelopes: %v", lerr)
		}
		for _, env := range envs {
			if env.Type == events.LLMFailed || env.Type == events.RunFailed {
				t.Fatalf("unexpected failure event %s recorded on parent cancel", env.Type)
			}
		}
		st, ferr := state.Fold(envs)
		if ferr != nil {
			t.Fatalf("fold: %v", ferr)
		}
		if st.PendingLLM == nil {
			t.Fatalf("expected PendingLLM to remain set for Resume")
		}

		// Resume completes cleanly.
		res, rerr := Resume(context.Background(), ResumeConfig{
			DataDir:  dataDir,
			RunID:    runID,
			Provider: llm.NewScriptedProvider(llm.Response{Text: "after cancel", StopReason: "end_turn"}),
			Tools:    tools.NewRegistry(),
		})
		if rerr != nil || res.State.Status != state.StatusCompleted || res.FinalText != "after cancel" {
			t.Fatalf("resume after cancel failed: res=%+v err=%v", res, rerr)
		}
	})

	t.Run("llm_parent_deadline", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "data")
		runID := "run-pdeadline-llm"
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()

		p := llm.NewFuncProvider(func(pctx context.Context, _ llm.Request) (llm.Response, error) {
			<-pctx.Done()
			return llm.Response{}, pctx.Err()
		})

		_, err := Run(ctx, Config{
			DataDir:  dataDir,
			RunID:    runID,
			Task:     "parent deadline during llm",
			Agent:    events.AgentConfig{Model: "m1"},
			Provider: p,
			Tools:    tools.NewRegistry(),
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}

		envs, lerr := LoadEnvelopes(dataDir, runID)
		if lerr != nil {
			t.Fatalf("load envelopes: %v", lerr)
		}
		for _, env := range envs {
			if env.Type == events.LLMFailed || env.Type == events.RunFailed || env.Type == events.DeadlineExceeded {
				t.Fatalf("unexpected event %s recorded on parent deadline", env.Type)
			}
		}
		st, ferr := state.Fold(envs)
		if ferr != nil {
			t.Fatalf("fold: %v", ferr)
		}
		if st.PendingLLM == nil {
			t.Fatalf("expected PendingLLM to remain set for Resume")
		}
	})

	for _, tc := range []struct {
		name    string
		cancel  bool
		wantErr error
		swallow bool
	}{
		{"tool_parent_cancel", true, context.Canceled, false},
		{"tool_parent_cancel_swallowed", true, context.Canceled, true},
		{"tool_parent_deadline", false, context.DeadlineExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "data")
			runID := "run-" + tc.name
			started := make(chan struct{})
			bt := &blockingTool{name: "slow_tool", effect: events.EffectPure, swallow: tc.swallow, started: started}
			reg := tools.NewRegistry()
			_ = reg.Register(bt)

			var err error
			if tc.cancel {
				ctx, cancel := context.WithCancel(context.Background())
				go func() {
					<-started
					cancel()
				}()
				p := llm.NewScriptedProvider(llm.Response{
					Text:       "calling slow",
					StopReason: "tool_use",
					ToolCalls:  []llm.ToolCall{{Name: "slow_tool", Args: json.RawMessage(`{}`)}},
				})
				_, err = Run(ctx, Config{
					DataDir:  dataDir,
					RunID:    runID,
					Task:     tc.name,
					Agent:    events.AgentConfig{Model: "m1", Tools: []string{"slow_tool"}},
					Provider: p,
					Tools:    reg,
				})
			} else {
				// Seed up through durable ToolCallIntended so the parent deadline
				// always fires during tool execution even on slow-fsync CI runners.
				agentCfg := events.AgentConfig{Model: "m1", Tools: []string{"slow_tool"}}
				cfgHash, _ := events.CanonicalHash(agentCfg)
				seedRun(t, dataDir, runID, agentCfg,
					mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: tc.name, Config: agentCfg, ConfigHash: cfgHash}),
					mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
					mustEvent(t, 3, events.LLMResponded, events.LLMRespondedPayload{
						Step:        1,
						ResponseRef: events.InlineRef(`{"text":"calling slow"}`),
						StopReason:  "tool_use",
						ToolCalls:   []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "slow_tool", ArgsRef: events.InlineRef(`{}`)}},
					}),
					mustEvent(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
						Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "slow_tool", ArgsRef: events.InlineRef(`{}`), EffectClass: events.EffectPure, IdempotencyKey: IdempotencyKey(runID, "s1-c0"), Attempt: 1}},
					}),
				)
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cancel()
				_, err = Resume(ctx, ResumeConfig{
					DataDir:  dataDir,
					RunID:    runID,
					Provider: llm.NewScriptedProvider(),
					Tools:    reg,
				})
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}

			envs, lerr := LoadEnvelopes(dataDir, runID)
			if lerr != nil {
				t.Fatalf("load envelopes: %v", lerr)
			}
			for _, env := range envs {
				if env.Type == events.ToolCallFinished || env.Type == events.RunFailed {
					t.Fatalf("unexpected %s recorded on parent ctx expiry", env.Type)
				}
			}
			st, ferr := state.Fold(envs)
			if ferr != nil {
				t.Fatalf("fold: %v", ferr)
			}
			if cs := st.Calls["s1-c0"]; cs == nil || cs.Status != state.CallIntended {
				t.Fatalf("expected call s1-c0 to remain CallIntended, got %+v", cs)
			}
		})
	}
}

func TestPerToolTimeoutOnReconcilableOrAtMostOnceStopsForAttention(t *testing.T) {
	for _, tc := range []struct {
		name    string
		effect  events.EffectClass
		swallow bool
	}{
		{"reconcilable_err", events.EffectReconcilable, false},
		{"at_most_once_err", events.EffectAtMostOnce, false},
		{"at_most_once_swallowed", events.EffectAtMostOnce, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "data")
			runID := "run-timeout-" + tc.name
			bt := &blockingTool{
				name:    "risky_timeout",
				effect:  tc.effect,
				timeout: 30 * time.Millisecond,
				swallow: tc.swallow,
			}
			reg := tools.NewRegistry()
			_ = reg.Register(bt)
			p := llm.NewScriptedProvider(
				llm.Response{
					Text:       "calling risky",
					StopReason: "tool_use",
					ToolCalls:  []llm.ToolCall{{Name: "risky_timeout", Args: json.RawMessage(`{}`)}},
				},
				llm.Response{Text: "must not reach"},
			)

			res, err := Run(context.Background(), Config{
				DataDir:  dataDir,
				RunID:    runID,
				Task:     tc.name,
				Agent:    events.AgentConfig{Model: "m1", Tools: []string{"risky_timeout"}},
				Provider: p,
				Tools:    reg,
			})
			if err != nil {
				t.Fatalf("run err = %v, want nil with NeedsAttention", err)
			}
			if res.State.Status != state.StatusNeedsAttention {
				t.Fatalf("status = %q, want %q", res.State.Status, state.StatusNeedsAttention)
			}
			if len(res.InDoubtCalls) != 1 || res.InDoubtCalls[0] != "s1-c0" {
				t.Fatalf("InDoubtCalls = %v, want [s1-c0]", res.InDoubtCalls)
			}
			if bt.calls.Load() != 1 {
				t.Fatalf("tool called %d times, want 1 (no retry)", bt.calls.Load())
			}

			envs, lerr := LoadEnvelopes(dataDir, runID)
			if lerr != nil {
				t.Fatalf("load envelopes: %v", lerr)
			}
			for _, env := range envs {
				if env.Type == events.ToolCallFinished {
					t.Fatalf("ToolCallFinished must NOT be recorded on unknown-outcome timeout")
				}
			}
		})
	}
}

func TestRunRejectsExistingRunIDBeforeWritingAnything(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	runID := "run-existing"
	rDir := runDir(dataDir, runID)
	if err := os.MkdirAll(rDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	sentinelMeta := []byte(`{"sentinel":"do-not-overwrite"}`)
	metaPath := filepath.Join(rDir, "meta.json")
	if err := os.WriteFile(metaPath, sentinelMeta, 0o644); err != nil {
		t.Fatalf("write sentinel meta: %v", err)
	}

	_, err := Run(context.Background(), Config{
		DataDir:  dataDir,
		RunID:    runID,
		Task:     "should fail",
		Agent:    events.AgentConfig{Model: "m1"},
		Provider: llm.NewScriptedProvider(llm.Response{Text: "never"}),
		Tools:    tools.NewRegistry(),
	})
	if !errors.Is(err, ErrRunExists) {
		t.Fatalf("err = %v, want ErrRunExists", err)
	}

	// meta.json must be untouched and NO LOCK or segment files created.
	gotMeta, rerr := os.ReadFile(metaPath)
	if rerr != nil || string(gotMeta) != string(sentinelMeta) {
		t.Fatalf("meta.json was modified: got %q err=%v", gotMeta, rerr)
	}
	entries, derr := os.ReadDir(rDir)
	if derr != nil {
		t.Fatalf("readdir: %v", derr)
	}
	if len(entries) != 1 || entries[0].Name() != "meta.json" {
		t.Fatalf("Run wrote unexpected files into existing run dir: %v", entries)
	}
}

type cancelAfterSuccessTool struct {
	name   string
	cancel context.CancelFunc
	calls  atomic.Int32
}

func (c *cancelAfterSuccessTool) Spec() tools.Spec {
	return tools.Spec{Name: c.name, Description: c.name, EffectClass: events.EffectAtMostOnce}
}

func (c *cancelAfterSuccessTool) Execute(_ context.Context, _ tools.Call) (tools.Result, error) {
	c.calls.Add(1)
	c.cancel()
	return tools.Result{Content: json.RawMessage(`{"committed":true}`)}, nil
}

func TestToolSuccessRecordedWhenParentContextCancelledMeanwhile(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	runID := "run-cancel-after-success"
	ctx, cancel := context.WithCancel(context.Background())

	tool := &cancelAfterSuccessTool{name: "commit_once", cancel: cancel}
	reg := tools.NewRegistry()
	if err := reg.Register(tool); err != nil {
		t.Fatalf("register: %v", err)
	}
	p := llm.NewScriptedProvider(
		llm.Response{
			Text:       "calling commit_once",
			StopReason: "tool_use",
			ToolCalls:  []llm.ToolCall{{Name: "commit_once", Args: json.RawMessage(`{}`)}},
		},
		llm.Response{Text: "after resume", StopReason: "end_turn"},
	)

	_, err := Run(ctx, Config{
		DataDir:  dataDir,
		RunID:    runID,
		Task:     "commit then cancel",
		Agent:    events.AgentConfig{Model: "m1", Tools: []string{"commit_once"}},
		Provider: p,
		Tools:    reg,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}

	envs, lerr := LoadEnvelopes(dataDir, runID)
	if lerr != nil {
		t.Fatalf("load envelopes: %v", lerr)
	}
	var finished *events.ToolCallFinishedPayload
	for _, env := range envs {
		if env.Type == events.ToolCallFinished {
			pay, derr := events.DecodePayload[events.ToolCallFinishedPayload](env)
			if derr != nil {
				t.Fatalf("decode finished: %v", derr)
			}
			finished = &pay
		}
	}
	if finished == nil {
		t.Fatalf("expected successful ToolCallFinished to be recorded despite parent cancel")
	}
	if finished.Status != events.ToolStatusOK || string(finished.ResultRef.Inline) != `{"committed":true}` {
		t.Fatalf("unexpected finished payload: %+v", finished)
	}

	// Resume must NOT re-run commit_once because its success was recorded.
	res, rerr := Resume(context.Background(), ResumeConfig{
		DataDir:  dataDir,
		RunID:    runID,
		Provider: llm.NewScriptedProvider(llm.Response{Text: "after resume", StopReason: "end_turn"}),
		Tools:    reg,
	})
	if rerr != nil || res.State.Status != state.StatusCompleted {
		t.Fatalf("resume failed: res=%+v err=%v", res, rerr)
	}
	if got := tool.calls.Load(); got != 1 {
		t.Fatalf("commit_once called %d times, want 1", got)
	}
}
