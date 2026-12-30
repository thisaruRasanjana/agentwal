package obs

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

func TestBuildAndFormatTimelineAllEventTypes(t *testing.T) {
	base := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	mk := func(seq uint64, offset time.Duration, typ events.Type, pay any) events.Envelope {
		env, err := events.NewEnvelope(seq, typ, base.Add(offset), pay)
		if err != nil {
			t.Fatalf("envelope %s: %v", typ, err)
		}
		return env
	}

	envs := []events.Envelope{
		mk(1, 0, events.RunStarted, events.RunStartedPayload{Task: "do work", Config: events.AgentConfig{Model: "m1"}}),
		mk(2, time.Second, events.RunResumed, events.RunResumedPayload{SessionDeadlineMS: 30000}),
		mk(3, 2*time.Second, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "abcdef1234567890"}),
		mk(4, 3*time.Second, events.LLMResponded, events.LLMRespondedPayload{Step: 1, StopReason: "tool_use", InputTokens: 50, OutputTokens: 20, LatencyMS: 340, ToolCalls: []events.RequestedToolCall{{CallID: "s1-c0", ToolName: "calc"}}}),
		mk(5, 4*time.Second, events.LLMFailed, events.LLMFailedPayload{Step: 2, ErrorClass: "rate_limit", StatusCode: 429, Attempts: 3, LatencyMS: 500, Retryable: true}),
		mk(6, 5*time.Second, events.ToolCallIntended, events.ToolCallIntendedPayload{Calls: []events.ToolCallIntent{{CallID: "s1-c0", ToolName: "calc", EffectClass: events.EffectPure, Attempt: 1}}}),
		mk(7, 5250*time.Millisecond, events.ToolCallFinished, events.ToolCallFinishedPayload{CallID: "s1-c0", Attempt: 1, Status: events.ToolStatusOK, DurationMS: 250}),
		mk(8, 6*time.Second, events.ToolCallResolved, events.ToolCallResolvedPayload{CallID: "s1-c0", Decision: events.ResolveSucceeded, ResultText: "ok"}),
		mk(9, 6500*time.Millisecond, events.RunNeedsAttention, events.RunNeedsAttentionPayload{CallIDs: []string{"s1-c0"}, Reason: "unknown outcome"}),
		mk(10, 7*time.Second, events.ForkPoint, events.ForkPointPayload{ParentRunID: "p1", ForkSeq: 9, OverrideConfig: events.AgentConfig{Model: "m2"}, OverrideConfigHash: "h2"}),
		mk(11, 8*time.Second, events.BudgetExceeded, events.BudgetExceededPayload{Kind: "max_steps", Limit: 10, Actual: 10}),
		mk(12, 9*time.Second, events.DeadlineExceeded, events.DeadlineExceededPayload{DeadlineMS: 30000}),
		mk(13, 10*time.Second, events.RunCompleted, events.RunCompletedPayload{FinalText: "all done"}),
		mk(14, 11*time.Second, events.RunFailed, events.RunFailedPayload{Reason: "boom"}),
		mk(15, 12*time.Second, events.RunCancelled, events.RunCancelledPayload{Reason: "user"}),
	}

	if len(envs) != len(events.CurrentSchemaVersions) {
		t.Fatalf("expected all %d event types, got %d", len(events.CurrentSchemaVersions), len(envs))
	}

	entries, err := BuildTimeline(envs)
	if err != nil {
		t.Fatalf("build timeline: %v", err)
	}
	if len(entries) != len(envs) {
		t.Fatalf("got %d entries, want %d", len(entries), len(envs))
	}
	// Verify derived duration on ToolCallFinished.
	if entries[6].DurationMS != 250 {
		t.Fatalf("ToolCallFinished duration = %d, want 250", entries[6].DurationMS)
	}

	text := FormatTimeline(entries)
	for _, wantSub := range []string{"run_started", "llm_responded", "llm_failed", "tool_call_intended", "tool_call_finished", "tool_call_resolved", "run_needs_attention", "fork_point", "budget_exceeded", "deadline_exceeded", "run_completed"} {
		if !strings.Contains(text, wantSub) {
			t.Fatalf("formatted timeline missing %q:\n%s", wantSub, text)
		}
	}

	rawJSON, err := FormatTimelineJSON(entries)
	if err != nil {
		t.Fatalf("format json: %v", err)
	}
	var decoded []Entry
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("unmarshal json: %v", err)
	}
	if len(decoded) != len(envs) {
		t.Fatalf("decoded len = %d, want %d", len(decoded), len(envs))
	}
}
