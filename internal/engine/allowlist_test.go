package engine

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/state"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

type countingTool struct {
	name   string
	effect events.EffectClass
	calls  atomic.Int32
}

func (c *countingTool) Spec() tools.Spec {
	return tools.Spec{Name: c.name, Description: c.name, EffectClass: c.effect}
}

func (c *countingTool) Execute(_ context.Context, _ tools.Call) (tools.Result, error) {
	c.calls.Add(1)
	return tools.Result{Content: json.RawMessage(`{"ok":true}`)}, nil
}

func TestAgentConfigToolsRestrictsVisibleAndExecutableTools(t *testing.T) {
	allowed := &countingTool{name: "allowed_tool", effect: events.EffectPure}
	blocked := &countingTool{name: "blocked_tool", effect: events.EffectPure}

	reg := tools.NewRegistry()
	if err := reg.Register(allowed); err != nil {
		t.Fatalf("register allowed: %v", err)
	}
	if err := reg.Register(blocked); err != nil {
		t.Fatalf("register blocked: %v", err)
	}

	provider := llm.NewScriptedProvider(
		llm.Response{
			Text:       "calling both",
			StopReason: "tool_use",
			ToolCalls: []llm.ToolCall{
				{Name: "allowed_tool", Args: json.RawMessage(`{}`)},
				{Name: "blocked_tool", Args: json.RawMessage(`{}`)},
			},
		},
		llm.Response{
			Text:       "done",
			StopReason: "end_turn",
		},
	)

	res, err := Run(context.Background(), Config{
		DataDir: filepath.Join(t.TempDir(), "data"),
		Task:    "check allowlist",
		Agent: events.AgentConfig{
			Model: "scripted",
			Tools: []string{"allowed_tool"},
		},
		Provider: provider,
		Tools:    reg,
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if res.State.Status != state.StatusCompleted {
		t.Fatalf("status = %q, want completed", res.State.Status)
	}

	// Model must ONLY see allowed_tool in every request.
	reqs := provider.Requests()
	if len(reqs) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(reqs))
	}
	for i, req := range reqs {
		if len(req.Tools) != 1 || req.Tools[0].Name != "allowed_tool" {
			t.Fatalf("req[%d].Tools = %+v, want only [allowed_tool]", i, req.Tools)
		}
	}

	// allowed_tool executed once; blocked_tool must NEVER execute.
	if got := allowed.calls.Load(); got != 1 {
		t.Fatalf("allowed_tool calls = %d, want 1", got)
	}
	if got := blocked.calls.Load(); got != 0 {
		t.Fatalf("blocked_tool executed %d times, want 0", got)
	}

	// blocked_tool must have an error ToolCallFinished recorded.
	cs := res.State.Calls["s1-c1"]
	if cs == nil || cs.ResultStatus != events.ToolStatusError {
		t.Fatalf("expected error result for blocked call s1-c1, got %+v", cs)
	}
	if !strings.Contains(string(cs.ResultRef.Inline), "not allowed") {
		t.Fatalf("expected 'not allowed' in result, got %s", cs.ResultRef.Inline)
	}
}

func TestEmptyAgentConfigToolsDeniesAllRegisteredTools(t *testing.T) {
	tool := &countingTool{name: "secret_tool", effect: events.EffectPure}
	reg := tools.NewRegistry()
	if err := reg.Register(tool); err != nil {
		t.Fatalf("register: %v", err)
	}

	provider := llm.NewScriptedProvider(
		llm.Response{
			Text:       "try secret",
			StopReason: "tool_use",
			ToolCalls:  []llm.ToolCall{{Name: "secret_tool", Args: json.RawMessage(`{}`)}},
		},
		llm.Response{Text: "done", StopReason: "end_turn"},
	)

	res, err := Run(context.Background(), Config{
		DataDir:  filepath.Join(t.TempDir(), "data"),
		Task:     "empty allowlist",
		Agent:    events.AgentConfig{Model: "scripted"},
		Provider: provider,
		Tools:    reg,
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(provider.Requests()[0].Tools) != 0 {
		t.Fatalf("expected 0 visible tools, got %+v", provider.Requests()[0].Tools)
	}
	if tool.calls.Load() != 0 {
		t.Fatalf("secret_tool executed despite empty allowlist")
	}
	if cs := res.State.Calls["s1-c0"]; cs == nil || cs.ResultStatus != events.ToolStatusError {
		t.Fatalf("expected error result for denied call, got %+v", cs)
	}
}
