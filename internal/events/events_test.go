package events

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestEncodeDecodeRoundTripAllEventTypes(t *testing.T) {
	ts := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	cases := []struct {
		typ     Type
		payload any
	}{
		{
			RunStarted,
			RunStartedPayload{
				Task:       "summarize README",
				Config:     AgentConfig{Model: "claude-test", SystemPrompt: "be brief", Tools: []string{"calc"}, TemperatureBPS: 0},
				ConfigHash: "cfg-hash-1",
				Limits:     Limits{MaxSteps: 10, MaxTokens: 50000, MaxCostMicros: 2_000_000},
			},
		},
		{RunResumed, RunResumedPayload{SessionDeadlineMS: 60000}},
		{LLMRequested, LLMRequestedPayload{Step: 1, RequestHash: "req-1", RequestRef: InlineRef(`{"messages":[]}`)}},
		{
			LLMResponded,
			LLMRespondedPayload{
				Step:          1,
				ResponseRef:   InlineRef(`{"text":"calling calc"}`),
				StopReason:    "tool_use",
				InputTokens:   100,
				OutputTokens:  40,
				CostMicros:    1500,
				LatencyMS:     320,
				Attempts:      1,
				ToolCalls:     []RequestedToolCall{{CallID: "s1-c0", ProviderCallID: "toolu_1", Position: 0, ToolName: "calc", ArgsRef: InlineRef(`{"expr":"1+1"}`)}},
			},
		},
		{LLMFailed, LLMFailedPayload{Step: 2, ErrorClass: "rate_limit", StatusCode: 429, Attempts: 3, LatencyMS: 1200, Retryable: true}},
		{
			ToolCallIntended,
			ToolCallIntendedPayload{
				Calls: []ToolCallIntent{
					{
						CallID:         "s1-c0",
						ProviderCallID: "toolu_1",
						Step:           1,
						Position:       0,
						ToolName:       "calc",
						ArgsRef:        InlineRef(`{"expr":"1+1"}`),
						EffectClass:    EffectPure,
						IdempotencyKey: "idem-1",
						Attempt:        1,
					},
				},
			},
		},
		{ToolCallFinished, ToolCallFinishedPayload{CallID: "s1-c0", Attempt: 1, Status: ToolStatusOK, Retryable: false, Reconciled: false, ResultRef: InlineRef(`"2"`), DurationMS: 5}},
		{ToolCallResolved, ToolCallResolvedPayload{CallID: "s1-c0", Decision: ResolveSucceeded, ResultText: "verified manually"}},
		{RunNeedsAttention, RunNeedsAttentionPayload{CallIDs: []string{"s1-c0"}, Reason: "at_most_once call in doubt"}},
		{ForkPoint, ForkPointPayload{ParentRunID: "parent-1", ForkSeq: 5, OverrideConfig: AgentConfig{Model: "claude-2"}, OverrideConfigHash: "cfg-hash-2"}},
		{BudgetExceeded, BudgetExceededPayload{Kind: "max_steps", Limit: 10, Actual: 10}},
		{DeadlineExceeded, DeadlineExceededPayload{DeadlineMS: 60000}},
		{RunCompleted, RunCompletedPayload{FinalText: "done"}},
		{RunFailed, RunFailedPayload{Reason: "provider auth error"}},
		{RunCancelled, RunCancelledPayload{Reason: "operator cancel"}},
	}

	if len(cases) != len(CurrentSchemaVersions) {
		t.Fatalf("test covers %d event types, schema table has %d", len(cases), len(CurrentSchemaVersions))
	}

	for i, tc := range cases {
		t.Run(string(tc.typ), func(t *testing.T) {
			env, err := NewEnvelope(uint64(i+1), tc.typ, ts, tc.payload)
			if err != nil {
				t.Fatalf("new envelope: %v", err)
			}
			raw, err := Encode(env)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			got, err := Decode(raw)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if got.Seq != uint64(i+1) || got.Type != tc.typ || got.SchemaVersion != CurrentSchemaVersions[tc.typ] {
				t.Fatalf("decoded envelope header mismatch: %+v", got)
			}
		})
	}
}

func TestDecodeRejectsUnknownTypeAndNewerSchemaVersion(t *testing.T) {
	rawUnknown := []byte(`{"seq":1,"type":"future_event","schema_version":1,"ts":"2026-12-23T00:00:00Z","payload":{}}`)
	if _, err := Decode(rawUnknown); !errors.Is(err, ErrUnknownEventType) {
		t.Fatalf("unknown type: got %v, want ErrUnknownEventType", err)
	}

	rawNewer := []byte(`{"seq":1,"type":"run_started","schema_version":999,"ts":"2026-12-23T00:00:00Z","payload":{}}`)
	if _, err := Decode(rawNewer); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("newer schema: got %v, want ErrUnsupportedSchema", err)
	}

	rawZeroVer := []byte(`{"seq":1,"type":"run_started","schema_version":0,"ts":"2026-12-23T00:00:00Z","payload":{}}`)
	if _, err := Decode(rawZeroVer); !errors.Is(err, ErrUnsupportedSchema) {
		t.Fatalf("zero schema: got %v, want ErrUnsupportedSchema", err)
	}
}

func TestCanonicalJSON(t *testing.T) {
	in1 := []byte(`{ "z" : 1 , "a" : { "d" : "<tag&val>", "c" : 42 } }`)
	in2 := []byte(`{"a":{"c":42,"d":"<tag&val>"},"z":1}`)

	c1, err := CanonicalizeJSON(in1)
	if err != nil {
		t.Fatalf("c1: %v", err)
	}
	c2, err := CanonicalizeJSON(in2)
	if err != nil {
		t.Fatalf("c2: %v", err)
	}
	want := `{"a":{"c":42,"d":"<tag&val>"},"z":1}`
	if string(c1) != want {
		t.Fatalf("c1 = %s, want %s", c1, want)
	}
	if !bytes.Equal(c1, c2) {
		t.Fatalf("canonical forms differ: %s vs %s", c1, c2)
	}

	// Ensure no HTML escaping happened.
	if bytes.Contains(c1, []byte(`\u003c`)) || bytes.Contains(c1, []byte(`\u0026`)) {
		t.Fatalf("canonical JSON escaped HTML characters: %s", c1)
	}

	// Large integer preserved with UseNumber (no float64 rounding).
	big := []byte(`{"id":9007199254740993}`)
	cbig, err := CanonicalizeJSON(big)
	if err != nil {
		t.Fatalf("cbig: %v", err)
	}
	if string(cbig) != `{"id":9007199254740993}` {
		t.Fatalf("large int lost precision: %s", cbig)
	}

	// Hash matches across equivalent inputs.
	h1, err := CanonicalHash(json.RawMessage(in1))
	if err != nil {
		t.Fatalf("h1: %v", err)
	}
	h2, err := CanonicalHash(json.RawMessage(in2))
	if err != nil {
		t.Fatalf("h2: %v", err)
	}
	if h1 != h2 || len(h1) != 64 {
		t.Fatalf("hashes: h1=%q h2=%q", h1, h2)
	}
}

func TestEffectClassDefaultsToAtMostOnce(t *testing.T) {
	if got := NormalizeEffectClass(""); got != EffectAtMostOnce {
		t.Fatalf("empty effect class = %q, want %q", got, EffectAtMostOnce)
	}
	if got := NormalizeEffectClass("bogus"); got != EffectAtMostOnce {
		t.Fatalf("unknown effect class = %q, want %q", got, EffectAtMostOnce)
	}
	if got := NormalizeEffectClass(EffectPure); got != EffectPure {
		t.Fatalf("pure = %q, want %q", got, EffectPure)
	}
}
