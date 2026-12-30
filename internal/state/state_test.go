package state

import (
	"errors"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

func TestStatePackageImportBan(t *testing.T) {
	banned := map[string]bool{
		"time":          true,
		"math/rand":     true,
		"math/rand/v2":  true,
		"crypto/rand":   true,
		"os":            true,
		"os/exec":       true,
		"net":           true,
		"net/http":      true,
		"io":            true,
		"io/fs":         true,
		"path/filepath": true,
		"syscall":       true,
	}

	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	fset := token.NewFileSet()
	checked := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join(".", name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		checked++
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("unquote %s: %v", imp.Path.Value, err)
			}
			if banned[p] {
				t.Fatalf("internal/state/%s imports banned package %q", name, p)
			}
		}
	}
	if checked == 0 {
		t.Fatalf("expected to inspect at least one non-test Go file")
	}
}

func mustEnv(t *testing.T, seq uint64, typ events.Type, payload any) events.Envelope {
	t.Helper()
	env, err := events.NewEnvelope(seq, typ, time.Time{}, payload)
	if err != nil {
		t.Fatalf("envelope %s: %v", typ, err)
	}
	return env
}

func TestGoldenParallelToolCompletionOrderInvariant(t *testing.T) {
	baseEvents := []events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{
			Task:       "compute three things",
			Config:     events.AgentConfig{Model: "m1", Tools: []string{"calc"}},
			ConfigHash: "h1",
			Limits:     events.Limits{MaxSteps: 5, MaxTokens: 10000, MaxCostMicros: 1_000_000},
		}),
		mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
		mustEnv(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:         1,
			ResponseRef:  events.InlineRef(`{"text":"running tools"}`),
			StopReason:   "tool_use",
			InputTokens:  10,
			OutputTokens: 20,
			CostMicros:   500,
			ToolCalls: []events.RequestedToolCall{
				{CallID: "s1-c0", ProviderCallID: "p0", Position: 0, ToolName: "calc", ArgsRef: events.InlineRef(`{"x":0}`)},
				{CallID: "s1-c1", ProviderCallID: "p1", Position: 1, ToolName: "calc", ArgsRef: events.InlineRef(`{"x":1}`)},
				{CallID: "s1-c2", ProviderCallID: "p2", Position: 2, ToolName: "calc", ArgsRef: events.InlineRef(`{"x":2}`)},
			},
		}),
		mustEnv(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{
				{CallID: "s1-c0", ProviderCallID: "p0", Step: 1, Position: 0, ToolName: "calc", EffectClass: events.EffectPure, IdempotencyKey: "k0", Attempt: 1},
				{CallID: "s1-c1", ProviderCallID: "p1", Step: 1, Position: 1, ToolName: "calc", EffectClass: events.EffectPure, IdempotencyKey: "k1", Attempt: 1},
				{CallID: "s1-c2", ProviderCallID: "p2", Step: 1, Position: 2, ToolName: "calc", EffectClass: events.EffectPure, IdempotencyKey: "k2", Attempt: 1},
			},
		}),
	}

	inOrder := append(append([]events.Envelope(nil), baseEvents...),
		mustEnv(t, 5, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c0", Attempt: 1, Status: events.ToolStatusOK, ResultRef: events.InlineRef(`"r0"`)}),
		mustEnv(t, 6, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c1", Attempt: 1, Status: events.ToolStatusOK, ResultRef: events.InlineRef(`"r1"`)}),
		mustEnv(t, 7, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c2", Attempt: 1, Status: events.ToolStatusOK, ResultRef: events.InlineRef(`"r2"`)}),
	)

	outOfOrder := append(append([]events.Envelope(nil), baseEvents...),
		mustEnv(t, 5, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c2", Attempt: 1, Status: events.ToolStatusOK, ResultRef: events.InlineRef(`"r2"`)}),
		mustEnv(t, 6, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c0", Attempt: 1, Status: events.ToolStatusOK, ResultRef: events.InlineRef(`"r0"`)}),
		mustEnv(t, 7, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c1", Attempt: 1, Status: events.ToolStatusOK, ResultRef: events.InlineRef(`"r1"`)}),
	)

	s1, err := Fold(inOrder)
	if err != nil {
		t.Fatalf("fold in-order: %v", err)
	}
	s2, err := Fold(outOfOrder)
	if err != nil {
		t.Fatalf("fold out-of-order: %v", err)
	}

	if len(s1.Messages) != len(s2.Messages) {
		t.Fatalf("message count mismatch: %d vs %d", len(s1.Messages), len(s2.Messages))
	}
	for i := range s1.Messages {
		if s1.Messages[i].Role != s2.Messages[i].Role || s1.Messages[i].CallID != s2.Messages[i].CallID {
			t.Fatalf("msg[%d] mismatch: %+v vs %+v", i, s1.Messages[i], s2.Messages[i])
		}
	}
	// Verify tool messages are in emitted position order: c0, c1, c2.
	toolMsgs := s2.Messages[len(s2.Messages)-3:]
	for i, want := range []string{"s1-c0", "s1-c1", "s1-c2"} {
		if toolMsgs[i].CallID != want {
			t.Fatalf("toolMsgs[%d].CallID = %q, want %q", i, toolMsgs[i].CallID, want)
		}
	}

	// Next decision after all tool results complete is CallLLM.
	act := Decide(s2)
	if act.Kind != ActionCallLLM {
		t.Fatalf("decide after tool completion = %v, want ActionCallLLM", act.Kind)
	}
}

func TestDecideBudgetsAndClockFreeStates(t *testing.T) {
	// MaxSteps budget trips inside Decide.
	s, err := Fold([]events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{
			Task:   "t",
			Limits: events.Limits{MaxSteps: 1},
		}),
		mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}),
		mustEnv(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:       1,
			StopReason: "tool_use",
			ToolCalls:  []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "calc"}},
		}),
		mustEnv(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "calc", EffectClass: events.EffectPure, IdempotencyKey: "k0", Attempt: 1}},
		}),
		mustEnv(t, 5, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c0", Attempt: 1, Status: events.ToolStatusOK}),
	})
	if err != nil {
		t.Fatalf("fold: %v", err)
	}
	act := Decide(s)
	if act.Kind != ActionBudgetExceeded || act.BudgetKind != "max_steps" {
		t.Fatalf("got (%v, %q), want (ActionBudgetExceeded, max_steps)", act.Kind, act.BudgetKind)
	}

	// MaxCost budget trips from recorded LLMResponded cost.
	sCost, err := Fold([]events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{
			Task:   "t",
			Limits: events.Limits{MaxCostMicros: 1000},
		}),
		mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}),
		mustEnv(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:       1,
			StopReason: "tool_use",
			CostMicros: 1000,
			ToolCalls:  []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "calc"}},
		}),
		mustEnv(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "calc", EffectClass: events.EffectPure, IdempotencyKey: "k0", Attempt: 1}},
		}),
		mustEnv(t, 5, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c0", Attempt: 1, Status: events.ToolStatusOK}),
	})
	if err != nil {
		t.Fatalf("fold cost: %v", err)
	}
	actCost := Decide(sCost)
	if actCost.Kind != ActionBudgetExceeded || actCost.BudgetKind != "max_cost" {
		t.Fatalf("got (%v, %q), want (ActionBudgetExceeded, max_cost)", actCost.Kind, actCost.BudgetKind)
	}

	// MaxTokens budget trips from recorded usage.
	sTok, err := Fold([]events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{
			Task:   "t",
			Limits: events.Limits{MaxTokens: 50},
		}),
		mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}),
		mustEnv(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:         1,
			StopReason:   "tool_use",
			InputTokens:  30,
			OutputTokens: 25,
			ToolCalls:    []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "calc"}},
		}),
		mustEnv(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "calc", EffectClass: events.EffectPure, IdempotencyKey: "k0", Attempt: 1}},
		}),
		mustEnv(t, 5, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c0", Attempt: 1, Status: events.ToolStatusOK}),
	})
	if err != nil {
		t.Fatalf("fold tok: %v", err)
	}
	actTok := Decide(sTok)
	if actTok.Kind != ActionBudgetExceeded || actTok.BudgetKind != "max_tokens" {
		t.Fatalf("got (%v, %q), want (ActionBudgetExceeded, max_tokens)", actTok.Kind, actTok.BudgetKind)
	}
}

func TestLifecycleEventsAndForkRefusesInDoubt(t *testing.T) {
	// DeadlineExceeded pauses run; RunResumed makes it Running again.
	s, err := Fold([]events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{Task: "t"}),
		mustEnv(t, 2, events.DeadlineExceeded, events.DeadlineExceededPayload{DeadlineMS: 1000}),
	})
	if err != nil {
		t.Fatalf("fold deadline: %v", err)
	}
	if s.Status != StatusPaused {
		t.Fatalf("status after deadline = %q, want %q", s.Status, StatusPaused)
	}
	if Decide(s).Kind != ActionWait {
		t.Fatalf("expected ActionWait when Paused")
	}

	s, err = Apply(s, mustEnv(t, 3, events.RunResumed, events.RunResumedPayload{SessionDeadlineMS: 1000}))
	if err != nil {
		t.Fatalf("apply resumed: %v", err)
	}
	if s.Status != StatusRunning || Decide(s).Kind != ActionCallLLM {
		t.Fatalf("after resume: status=%q decide=%v", s.Status, Decide(s).Kind)
	}

	// Retryable LLMFailed leaves run Paused (resumable).
	s, err = Apply(s, mustEnv(t, 4, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}))
	if err != nil {
		t.Fatalf("apply req: %v", err)
	}
	s, err = Apply(s, mustEnv(t, 5, events.LLMFailed, events.LLMFailedPayload{Step: 1, ErrorClass: "timeout", Retryable: true}))
	if err != nil {
		t.Fatalf("apply retryable llm fail: %v", err)
	}
	if s.Status != StatusPaused {
		t.Fatalf("retryable LLMFailed status = %q, want Paused", s.Status)
	}

	// Non-retryable LLMFailed leads to ActionFail.
	s2, err := Fold([]events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{Task: "t"}),
		mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}),
		mustEnv(t, 3, events.LLMFailed, events.LLMFailedPayload{Step: 1, ErrorClass: "auth", StatusCode: 401, Retryable: false}),
	})
	if err != nil {
		t.Fatalf("fold non-retryable: %v", err)
	}
	if act := Decide(s2); act.Kind != ActionFail {
		t.Fatalf("non-retryable LLMFailed decide = %v, want ActionFail", act.Kind)
	}

	// ToolCallIntended followed by ForkPoint must be refused (in-doubt call).
	sInDoubt, err := Fold([]events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{Task: "t"}),
		mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}),
		mustEnv(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:       1,
			StopReason: "tool_use",
			ToolCalls:  []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "ledger_append"}},
		}),
		mustEnv(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "ledger_append", EffectClass: events.EffectAtMostOnce, IdempotencyKey: "k0", Attempt: 1}},
		}),
	})
	if err != nil {
		t.Fatalf("fold in-doubt: %v", err)
	}
	if _, err := Apply(sInDoubt, mustEnv(t, 5, events.ForkPoint, events.ForkPointPayload{
		ParentRunID:        "parent",
		ForkSeq:            4,
		OverrideConfigHash: "h2",
	})); !errors.Is(err, ErrInDoubtCall) {
		t.Fatalf("fork with in-doubt call: got %v, want ErrInDoubtCall", err)
	}

	// Resolving the call as succeeded completes the step and allows fork.
	sResolved, err := Apply(sInDoubt, mustEnv(t, 5, events.ToolCallResolved, events.ToolCallResolvedPayload{
		CallID:     "s1-c0",
		Decision:   events.ResolveSucceeded,
		ResultText: "confirmed committed",
	}))
	if err != nil {
		t.Fatalf("resolve succeeded: %v", err)
	}
	if !sResolved.Messages[len(sResolved.Messages)-1].OperatorSupplied {
		t.Fatalf("expected operator-supplied marker on resolved tool message")
	}
	sForked, err := Apply(sResolved, mustEnv(t, 6, events.ForkPoint, events.ForkPointPayload{
		ParentRunID:        "parent",
		ForkSeq:            5,
		OverrideConfig:     events.AgentConfig{Model: "m2"},
		OverrideConfigHash: "h2",
	}))
	if err != nil {
		t.Fatalf("fork after resolve: %v", err)
	}
	if sForked.Config.Model != "m2" || sForked.ConfigHash != "h2" {
		t.Fatalf("fork override not applied: %+v %q", sForked.Config, sForked.ConfigHash)
	}
}

func TestResolveRetryKeepsIdempotencyKeyAndIncrementsAttempt(t *testing.T) {
	s, err := Fold([]events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{Task: "t"}),
		mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}),
		mustEnv(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:       1,
			StopReason: "tool_use",
			ToolCalls:  []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "shell_exec"}},
		}),
		mustEnv(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "shell_exec", EffectClass: events.EffectAtMostOnce, IdempotencyKey: "stable-key", Attempt: 1}},
		}),
		mustEnv(t, 5, events.ToolCallResolved, events.ToolCallResolvedPayload{
			CallID:   "s1-c0",
			Decision: events.ResolveRetry,
			Note:     "operator confirmed safe to retry",
		}),
	})
	if err != nil {
		t.Fatalf("fold retry: %v", err)
	}
	act := Decide(s)
	if act.Kind != ActionRunTools || len(act.ToolCalls) != 1 {
		t.Fatalf("decide after retry = %+v, want ActionRunTools with 1 call", act)
	}
	if act.ToolCalls[0].Attempt != 2 || act.ToolCalls[0].IdempotencyKey != "stable-key" {
		t.Fatalf("retry intent = %+v, want attempt=2 key=stable-key", act.ToolCalls[0])
	}
}

func TestApplyRejectsNewerSchemaVersionAndTerminalEvents(t *testing.T) {
	bad := events.Envelope{
		Seq:           1,
		Type:          events.RunStarted,
		SchemaVersion: 99,
		Payload:       []byte(`{}`),
	}
	if _, err := Apply(New(), bad); !errors.Is(err, events.ErrUnsupportedSchema) {
		t.Fatalf("apply newer schema: got %v, want ErrUnsupportedSchema", err)
	}

	// Terminal statuses.
	for _, tc := range []struct {
		typ  events.Type
		pay  any
		want Status
	}{
		{events.RunCompleted, events.RunCompletedPayload{FinalText: "ok"}, StatusCompleted},
		{events.RunFailed, events.RunFailedPayload{Reason: "err"}, StatusFailed},
		{events.RunCancelled, events.RunCancelledPayload{Reason: "stop"}, StatusCancelled},
	} {
		s, err := Fold([]events.Envelope{
			mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{Task: "t"}),
			mustEnv(t, 2, tc.typ, tc.pay),
		})
		if err != nil {
			t.Fatalf("fold %s: %v", tc.typ, err)
		}
		if s.Status != tc.want {
			t.Fatalf("%s: status=%q want %q", tc.typ, s.Status, tc.want)
		}
		if Decide(s).Kind != ActionWait {
			t.Fatalf("%s: expected ActionWait", tc.typ)
		}
	}
}

func TestRunNeedsAttentionStaysUntilAllInDoubtResolved(t *testing.T) {
	base, err := Fold([]events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{Task: "two risky calls"}),
		mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}),
		mustEnv(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:       1,
			StopReason: "tool_use",
			ToolCalls: []events.RequestedToolCall{
				{CallID: "s1-c0", Position: 0, ToolName: "a"},
				{CallID: "s1-c1", Position: 1, ToolName: "b"},
			},
		}),
		mustEnv(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{
				{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "a", EffectClass: events.EffectAtMostOnce, IdempotencyKey: "k0", Attempt: 1},
				{CallID: "s1-c1", Step: 1, Position: 1, ToolName: "b", EffectClass: events.EffectAtMostOnce, IdempotencyKey: "k1", Attempt: 1},
			},
		}),
		mustEnv(t, 5, events.RunNeedsAttention, events.RunNeedsAttentionPayload{
			CallIDs: []string{"s1-c0", "s1-c1"},
			Reason:  "unknown outcome",
		}),
	})
	if err != nil {
		t.Fatalf("fold base: %v", err)
	}
	if base.Status != StatusNeedsAttention {
		t.Fatalf("status = %q, want needs_attention", base.Status)
	}
	if base.Calls["s1-c0"].Status != CallInDoubt || base.Calls["s1-c1"].Status != CallInDoubt {
		t.Fatalf("expected both calls in_doubt, got c0=%q c1=%q", base.Calls["s1-c0"].Status, base.Calls["s1-c1"].Status)
	}

	// Resolving only c0 (including with retry!) must STAY in needs_attention while c1 is in doubt.
	for _, resPay := range []events.ToolCallResolvedPayload{
		{CallID: "s1-c0", Decision: events.ResolveSucceeded, ResultText: "ok"},
		{CallID: "s1-c0", Decision: events.ResolveFailed, ErrorMessage: "nope"},
		{CallID: "s1-c0", Decision: events.ResolveRetry, Note: "retry c0"},
	} {
		afterOne, err := Apply(base, mustEnv(t, 6, events.ToolCallResolved, resPay))
		if err != nil {
			t.Fatalf("resolve %s: %v", resPay.Decision, err)
		}
		if afterOne.Status != StatusNeedsAttention {
			t.Fatalf("after resolving only c0 with %s: status = %q, want needs_attention", resPay.Decision, afterOne.Status)
		}
		if Decide(afterOne).Kind != ActionWait {
			t.Fatalf("after resolving only c0 with %s: decide = %v, want ActionWait", resPay.Decision, Decide(afterOne).Kind)
		}
	}

	// Resolving both leaves no call in doubt and returns to Running.
	s1, err := Apply(base, mustEnv(t, 6, events.ToolCallResolved, events.ToolCallResolvedPayload{
		CallID: "s1-c0", Decision: events.ResolveRetry, Note: "retry c0",
	}))
	if err != nil {
		t.Fatalf("resolve c0 retry: %v", err)
	}
	s2, err := Apply(s1, mustEnv(t, 7, events.ToolCallResolved, events.ToolCallResolvedPayload{
		CallID: "s1-c1", Decision: events.ResolveSucceeded, ResultText: "ok c1",
	}))
	if err != nil {
		t.Fatalf("resolve c1 succeeded: %v", err)
	}
	if s2.Status != StatusRunning {
		t.Fatalf("after resolving both: status = %q, want running", s2.Status)
	}
}

func TestNeedsAttentionLeavesWhenLastInDoubtReconciledOrReIntended(t *testing.T) {
	base, err := Fold([]events.Envelope{
		mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{Task: "reconcile me"}),
		mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}),
		mustEnv(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:       1,
			StopReason: "tool_use",
			ToolCalls:  []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "rec"}},
		}),
		mustEnv(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "rec", EffectClass: events.EffectReconcilable, IdempotencyKey: "k0", Attempt: 1}},
		}),
		mustEnv(t, 5, events.RunNeedsAttention, events.RunNeedsAttentionPayload{
			CallIDs: []string{"s1-c0"},
			Reason:  "reconcile failed",
		}),
	})
	if err != nil {
		t.Fatalf("fold base: %v", err)
	}

	// Case 1: found via Reconcile -> ToolCallFinished(reconciled=true) leaves needs_attention.
	reconciled, err := Apply(base, mustEnv(t, 6, events.ToolCallFinished, events.ToolCallFinishedPayload{
		CallID: "s1-c0", Attempt: 1, Status: events.ToolStatusOK, Reconciled: true,
	}))
	if err != nil {
		t.Fatalf("apply reconciled finished: %v", err)
	}
	if reconciled.Status != StatusRunning {
		t.Fatalf("after reconciling last in-doubt call: status = %q, want running", reconciled.Status)
	}
	if Decide(reconciled).Kind != ActionCallLLM {
		t.Fatalf("decide after reconcile = %v, want ActionCallLLM", Decide(reconciled).Kind)
	}

	// Case 2: not found via Reconcile -> single-call ToolCallIntended leaves needs_attention.
	reIntended, err := Apply(base, mustEnv(t, 6, events.ToolCallIntended, events.ToolCallIntendedPayload{
		Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "rec", EffectClass: events.EffectReconcilable, IdempotencyKey: "k0", Attempt: 1}},
	}))
	if err != nil {
		t.Fatalf("apply re-intended: %v", err)
	}
	if reIntended.Status != StatusRunning {
		t.Fatalf("after re-intending last in-doubt call: status = %q, want running", reIntended.Status)
	}
	if Decide(reIntended).Kind != ActionExecuteTools {
		t.Fatalf("decide after re-intent = %v, want ActionExecuteTools", Decide(reIntended).Kind)
	}
}

func TestDecideAutoRetriesOnlyPureAndIdempotent(t *testing.T) {
	for _, tc := range []struct {
		effect    events.EffectClass
		wantKind  ActionKind
		wantRetry bool
	}{
		{events.EffectPure, ActionRunTools, true},
		{events.EffectIdempotent, ActionRunTools, true},
		{events.EffectReconcilable, ActionWait, false},
		{events.EffectAtMostOnce, ActionWait, false},
	} {
		t.Run(string(tc.effect), func(t *testing.T) {
			s, err := Fold([]events.Envelope{
				mustEnv(t, 1, events.RunStarted, events.RunStartedPayload{Task: "t"}),
				mustEnv(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1"}),
				mustEnv(t, 3, events.LLMResponded, events.LLMRespondedPayload{
					Step:       1,
					StopReason: "tool_use",
					ToolCalls:  []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "op"}},
				}),
				mustEnv(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
					Calls: []events.ToolCallIntent{{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "op", EffectClass: tc.effect, IdempotencyKey: "stable", Attempt: 1}},
				}),
				mustEnv(t, 5, events.ToolCallFinished, events.ToolCallFinishedPayload{
					CallID: "s1-c0", Attempt: 1, Status: events.ToolStatusError, Retryable: true,
				}),
			})
			if err != nil {
				t.Fatalf("fold: %v", err)
			}
			act := Decide(s)
			if act.Kind != tc.wantKind {
				t.Fatalf("%s: decide = %v, want %v", tc.effect, act.Kind, tc.wantKind)
			}
			if tc.wantRetry {
				if len(act.ToolCalls) != 1 || act.ToolCalls[0].Attempt != 2 || act.ToolCalls[0].IdempotencyKey != "stable" {
					t.Fatalf("%s: unexpected retry action: %+v", tc.effect, act.ToolCalls)
				}
			}
		})
	}
}
