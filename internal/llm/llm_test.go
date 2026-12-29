package llm

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestRequestHashDeterministicAndKeyOrderIndependent(t *testing.T) {
	req1 := Request{
		Model:          "scripted-v1",
		SystemPrompt:   "You are helpful.",
		TemperatureBPS: 0,
		MaxOutputToks:  1024,
		Messages: []Message{
			{Role: "user", Text: "Compute 2 + 2 <please & thanks>"},
		},
		Tools: []ToolSpec{
			{Name: "calc", Description: "arithmetic", InputSchema: json.RawMessage(`{"type":"object","properties":{"expr":{"type":"string"}}}`)},
		},
	}
	req2 := req1
	req2.Tools = []ToolSpec{
		{Name: "calc", Description: "arithmetic", InputSchema: json.RawMessage(`{ "properties" : { "expr" : { "type" : "string" } } , "type" : "object" }`)},
	}

	h1, err := RequestHash(req1)
	if err != nil {
		t.Fatalf("hash 1: %v", err)
	}
	h2, err := RequestHash(req2)
	if err != nil {
		t.Fatalf("hash 2: %v", err)
	}
	if h1 != h2 || len(h1) != 64 {
		t.Fatalf("hashes mismatch: h1=%q h2=%q", h1, h2)
	}

	req3 := req1
	req3.SystemPrompt = "Different prompt."
	h3, err := RequestHash(req3)
	if err != nil {
		t.Fatalf("hash 3: %v", err)
	}
	if h3 == h1 {
		t.Fatalf("expected different hash for changed system prompt")
	}
}

func TestScriptedProviderSequenceAndExhaustion(t *testing.T) {
	p := NewScriptedProvider(
		Response{Text: "first", StopReason: "end_turn", InputTokens: 10, OutputTokens: 5, CostMicros: 100},
		Response{Text: "second", StopReason: "end_turn", InputTokens: 12, OutputTokens: 6, CostMicros: 120},
	)

	r1, err := p.Complete(context.Background(), Request{Model: "m1"})
	if err != nil || r1.Text != "first" || r1.Attempts != 1 {
		t.Fatalf("r1 = (%+v, %v)", r1, err)
	}
	r2, err := p.Complete(context.Background(), Request{Model: "m1"})
	if err != nil || r2.Text != "second" {
		t.Fatalf("r2 = (%+v, %v)", r2, err)
	}
	if len(p.Requests()) != 2 {
		t.Fatalf("recorded %d requests, want 2", len(p.Requests()))
	}
	if _, err := p.Complete(context.Background(), Request{Model: "m1"}); !errors.Is(err, ErrScriptExhausted) {
		t.Fatalf("exhausted err = %v, want ErrScriptExhausted", err)
	}
}
