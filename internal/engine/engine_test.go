package engine

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/state"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

func TestEndToEndScriptedRunHappyPathAndDoubleFold(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	workDir := t.TempDir()

	reg := tools.NewRegistry()
	if err := reg.Register(tools.NewCalcTool()); err != nil {
		t.Fatalf("register calc: %v", err)
	}
	if err := reg.Register(tools.NewFSWriteTool(workDir)); err != nil {
		t.Fatalf("register fs_write: %v", err)
	}
	if err := reg.Register(tools.NewFSReadTool(workDir)); err != nil {
		t.Fatalf("register fs_read: %v", err)
	}

	provider := llm.NewScriptedProvider(
		llm.Response{
			Text:       "Let me compute 6 * 7 and write it to disk.",
			StopReason: "tool_use",
			ToolCalls: []llm.ToolCall{
				{ProviderCallID: "dup_id", Name: "calc", Args: json.RawMessage(`{"expr":"6 * 7"}`)},
				{ProviderCallID: "dup_id", Name: "fs_write", Args: json.RawMessage(`{"path":"answer.txt","content":"42"}`)},
			},
			InputTokens:  100,
			OutputTokens: 30,
			CostMicros:   1000,
		},
		llm.Response{
			Text:       "Now let me verify by reading it back.",
			StopReason: "tool_use",
			ToolCalls: []llm.ToolCall{
				{ProviderCallID: "read_1", Name: "fs_read", Args: json.RawMessage(`{"path":"answer.txt"}`)},
			},
			InputTokens:  120,
			OutputTokens: 20,
			CostMicros:   1200,
		},
		llm.Response{
			Text:         "The answer is 42 and answer.txt contains 42.",
			StopReason:   "end_turn",
			InputTokens:  140,
			OutputTokens: 25,
			CostMicros:   1400,
		},
	)

	res, err := Run(context.Background(), Config{
		DataDir: dataDir,
		Task:    "Compute 6 * 7, write it to answer.txt, read it back, and report.",
		Agent: events.AgentConfig{
			Model:        "scripted-test",
			SystemPrompt: "Be exact.",
			Tools:        []string{"calc", "fs_read", "fs_write"},
		},
		Limits: events.Limits{
			MaxSteps:      10,
			MaxTokens:     10000,
			MaxCostMicros: 1_000_000,
		},
		Provider: provider,
		Tools:    reg,
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if res.State.Status != state.StatusCompleted {
		t.Fatalf("status = %q, want %q", res.State.Status, state.StatusCompleted)
	}
	if res.FinalText != "The answer is 42 and answer.txt contains 42." {
		t.Fatalf("final text = %q", res.FinalText)
	}

	// Verify file side effect happened in workDir.
	gotFile, err := os.ReadFile(filepath.Join(workDir, "answer.txt"))
	if err != nil || string(gotFile) != "42" {
		t.Fatalf("answer.txt = (%q, %v)", gotFile, err)
	}

	// Duplicate provider call IDs in step 1 must get distinct engine call IDs.
	if _, ok := res.State.Calls["s1-c0"]; !ok {
		t.Fatalf("missing engine call ID s1-c0")
	}
	if _, ok := res.State.Calls["s1-c1"]; !ok {
		t.Fatalf("missing engine call ID s1-c1")
	}

	// Verify the log folds to the exact same RunState twice.
	envs, err := LoadEnvelopes(dataDir, res.RunID)
	if err != nil {
		t.Fatalf("load envelopes: %v", err)
	}
	f1, err := state.Fold(envs)
	if err != nil {
		t.Fatalf("fold 1: %v", err)
	}
	f2, err := state.Fold(envs)
	if err != nil {
		t.Fatalf("fold 2: %v", err)
	}
	if !reflect.DeepEqual(f1, f2) {
		t.Fatalf("double fold produced different RunState:\n%+v\nvs\n%+v", f1, f2)
	}

	// verify-log (WAL CRCs + seq continuity + blob SHA-256) passes.
	vrep, err := VerifyRun(dataDir, res.RunID)
	if err != nil || !vrep.WAL.OK || vrep.BlobsFailed != 0 {
		t.Fatalf("verify run failed: rep=%+v err=%v", vrep, err)
	}

	// meta.json exists and matches config hash.
	meta, err := ReadMeta(dataDir, res.RunID)
	if err != nil {
		t.Fatalf("read meta: %v", err)
	}
	if meta.RunID != res.RunID || meta.ConfigHash == "" {
		t.Fatalf("unexpected meta: %+v", meta)
	}
}

func TestLargePayloadOffloadedToBlobStoreAndVerified(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "data")
	bigText := strings.Repeat("A", 6000) // > 4 KiB threshold

	provider := llm.NewScriptedProvider(
		llm.Response{
			Text:         bigText,
			StopReason:   "end_turn",
			InputTokens:  10,
			OutputTokens: 200,
			CostMicros:   500,
		},
	)

	res, err := Run(context.Background(), Config{
		DataDir:  dataDir,
		Task:     "Emit a large response.",
		Agent:    events.AgentConfig{Model: "scripted-blob"},
		Provider: provider,
		Tools:    tools.NewRegistry(),
	})
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if res.FinalText != bigText {
		t.Fatalf("final text len = %d, want %d", len(res.FinalText), len(bigText))
	}

	vrep, err := VerifyRun(dataDir, res.RunID)
	if err != nil || vrep.BlobsChecked == 0 || vrep.BlobsFailed != 0 {
		t.Fatalf("expected blob verification to check >=1 blob: rep=%+v err=%v", vrep, err)
	}

	// Corrupt a blob and assert VerifyRun detects it.
	envs, err := LoadEnvelopes(dataDir, res.RunID)
	if err != nil {
		t.Fatalf("load envelopes: %v", err)
	}
	var blobRef string
	for _, env := range envs {
		if env.Type == events.LLMResponded {
			p, _ := events.DecodePayload[events.LLMRespondedPayload](env)
			blobRef = p.ResponseRef.BlobRef
		}
	}
	if len(blobRef) != 64 {
		t.Fatalf("expected blob ref on LLMResponded, got %q", blobRef)
	}
	bp := filepath.Join(dataDir, "blobs", blobRef[:2], blobRef)
	raw, err := os.ReadFile(bp)
	if err != nil {
		t.Fatalf("read blob: %v", err)
	}
	raw[0] ^= 0xFF
	if err := os.WriteFile(bp, raw, 0o644); err != nil {
		t.Fatalf("corrupt blob: %v", err)
	}
	if _, err := VerifyRun(dataDir, res.RunID); err == nil {
		t.Fatalf("expected VerifyRun to fail on corrupted blob")
	}
}

func TestBudgetAndDeadlineExceeded(t *testing.T) {
	// Deterministic max_steps budget.
	dataDir := filepath.Join(t.TempDir(), "data1")
	p := llm.NewScriptedProvider(
		llm.Response{
			Text:       "step 1",
			StopReason: "tool_use",
			ToolCalls:  []llm.ToolCall{{Name: "calc", Args: json.RawMessage(`{"expr":"1+1"}`)}},
		},
	)
	reg := tools.NewRegistry()
	_ = reg.Register(tools.NewCalcTool())

	res, err := Run(context.Background(), Config{
		DataDir:  dataDir,
		Task:     "Hit step limit.",
		Agent:    events.AgentConfig{Model: "m1", Tools: []string{"calc"}},
		Limits:   events.Limits{MaxSteps: 1},
		Provider: p,
		Tools:    reg,
	})
	if err != nil {
		t.Fatalf("run max_steps: %v", err)
	}
	if res.State.Status != state.StatusFailed || !strings.Contains(res.State.FailureReason, "max_steps") {
		t.Fatalf("expected failed max_steps, got status=%q reason=%q", res.State.Status, res.State.FailureReason)
	}

	// Per-session wall-clock deadline pauses run cleanly.
	dataDir2 := filepath.Join(t.TempDir(), "data2")
	slow := llm.NewFuncProvider(func(ctx context.Context, _ llm.Request) (llm.Response, error) {
		select {
		case <-time.After(2 * time.Second):
			return llm.Response{Text: "too late"}, nil
		case <-ctx.Done():
			return llm.Response{}, ctx.Err()
		}
	})
	res2, err := Run(context.Background(), Config{
		DataDir:         dataDir2,
		Task:            "Hit session deadline.",
		Agent:           events.AgentConfig{Model: "m1"},
		SessionDeadline: 40 * time.Millisecond,
		Provider:        slow,
		Tools:           reg,
	})
	if err != nil {
		t.Fatalf("run deadline: %v", err)
	}
	if res2.State.Status != state.StatusPaused {
		t.Fatalf("status after deadline = %q, want %q", res2.State.Status, state.StatusPaused)
	}
}
