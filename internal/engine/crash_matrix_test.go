//go:build failpoints

package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/events"
	"github.com/thisaruRasanjana/agentwal/internal/failpoint"
	"github.com/thisaruRasanjana/agentwal/internal/llm"
	"github.com/thisaruRasanjana/agentwal/internal/state"
	"github.com/thisaruRasanjana/agentwal/internal/tools"
)

// Note: os.Exit(137) keeps OS page-cache (unsynced) writes. This crash matrix
// proves recovery from PROCESS crashes, NOT power loss — including for the
// before-sync failpoints.

type crashAtMostOnceTool struct {
	counterPath string
}

func (c *crashAtMostOnceTool) Spec() tools.Spec {
	return tools.Spec{
		Name:        "amo_effect",
		Description: "Append one line to an external counter file (AtMostOnce).",
		EffectClass: events.EffectAtMostOnce,
	}
}

func (c *crashAtMostOnceTool) Execute(_ context.Context, call tools.Call) (tools.Result, error) {
	f, err := os.OpenFile(c.counterPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return tools.Result{}, err
	}
	if _, err := fmt.Fprintf(f, "%s\n", call.IdempotencyKey); err != nil {
		_ = f.Close()
		return tools.Result{}, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return tools.Result{}, err
	}
	if err := f.Close(); err != nil {
		return tools.Result{}, err
	}
	return tools.Result{Content: json.RawMessage(`{"effect":"applied"}`)}, nil
}

func crashRegistry(workDir, ledgerPath, amoPath string) *tools.Registry {
	reg := tools.NewRegistry()
	_ = reg.Register(tools.NewCalcTool())
	_ = reg.Register(tools.NewFSWriteTool(workDir))
	_ = reg.Register(tools.NewLedgerAppendTool(ledgerPath))
	_ = reg.Register(&crashAtMostOnceTool{counterPath: amoPath})
	return reg
}

func crashProvider() *llm.ScriptedProvider {
	bigNote := strings.Repeat("B", 5000) // > 4 KiB to force blobstore Put
	return llm.NewScriptedProvider(
		llm.Response{
			Text:       "step 1: " + bigNote,
			StopReason: "tool_use",
			ToolCalls: []llm.ToolCall{
				{Name: "calc", Args: json.RawMessage(`{"expr":"6 * 7"}`)},
				{Name: "fs_write", Args: json.RawMessage(`{"path":"out.txt","content":"42"}`)},
				{Name: "ledger_append", Args: json.RawMessage(`{"entry":"pay-1"}`)},
			},
			InputTokens:  100,
			OutputTokens: 20,
			CostMicros:   1000,
		},
		llm.Response{
			Text:       "step 2: risky side effect",
			StopReason: "tool_use",
			ToolCalls: []llm.ToolCall{
				{Name: "amo_effect", Args: json.RawMessage(`{"action":"once"}`)},
			},
			InputTokens:  120,
			OutputTokens: 20,
			CostMicros:   1200,
		},
		llm.Response{
			Text:         "done",
			StopReason:   "end_turn",
			InputTokens:  140,
			OutputTokens: 10,
			CostMicros:   1400,
		},
	)
}

func crashAgentConfig() events.AgentConfig {
	return events.AgentConfig{
		Model:        "scripted-crash",
		SystemPrompt: "crash matrix",
		Tools:        []string{"calc", "fs_write", "ledger_append", "amo_effect"},
	}
}

func readNonEmptyLines(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		t.Fatalf("read %s: %v", path, err)
	}
	var lines []string
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

// TestCrashSubprocessHelper is invoked only as a child process by TestCrashMatrix.
func TestCrashSubprocessHelper(t *testing.T) {
	role := os.Getenv("AGENTWAL_CRASH_ROLE")
	if role == "" {
		t.Skip("helper subprocess only")
	}
	dataDir := os.Getenv("AGENTWAL_CRASH_DATA")
	workDir := os.Getenv("AGENTWAL_CRASH_WORK")
	ledgerPath := os.Getenv("AGENTWAL_CRASH_LEDGER")
	amoPath := os.Getenv("AGENTWAL_CRASH_AMO")
	runID := os.Getenv("AGENTWAL_CRASH_RUNID")

	reg := crashRegistry(workDir, ledgerPath, amoPath)
	noSleep := func(context.Context, time.Duration) error { return nil }

	switch role {
	case "run":
		_, _ = Run(context.Background(), Config{
			DataDir:      dataDir,
			RunID:        runID,
			Task:         "crash matrix scenario",
			Agent:        crashAgentConfig(),
			Limits:       events.Limits{MaxSteps: 10},
			SegmentBytes: 400, // force segment rotation
			Provider:     crashProvider(),
			Tools:        reg,
			Sleep:        noSleep,
		})
	case "resume":
		_, _ = Resume(context.Background(), ResumeConfig{
			DataDir:              dataDir,
			RunID:                runID,
			SegmentBytes:         400,
			MaxReconcileAttempts: 2,
			Provider:             crashProvider(),
			Tools:                reg,
			Sleep:                noSleep,
		})
	case "resolve":
		_, _ = Resolve(ResolveConfig{
			DataDir:      dataDir,
			RunID:        runID,
			CallID:       os.Getenv("AGENTWAL_CRASH_CALLID"),
			Decision:     os.Getenv("AGENTWAL_CRASH_DECISION"),
			ResultText:   "resolved succeeded from counter file",
			ErrorMessage: "resolved failed from counter file",
			SegmentBytes: 400,
		})
	default:
		t.Fatalf("unknown role %q", role)
	}
}

func runCrashChild(t *testing.T, env map[string]string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashSubprocessHelper$")
	cmd.Env = append([]string{}, os.Environ()...)
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected child process to crash with exit code %d at failpoint %q, but it exited 0\noutput:\n%s",
			failpoint.ExitCode, env["AGENTWAL_FAILPOINT"], out)
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != failpoint.ExitCode {
		t.Fatalf("child exited with %v (want code %d) for failpoint %q\noutput:\n%s",
			err, failpoint.ExitCode, env["AGENTWAL_FAILPOINT"], out)
	}
}

func verifyCrashInvariants(t *testing.T, dataDir, runID, ledgerPath, amoPath string, res RunResult) {
	t.Helper()

	// 1. VerifyRun (framing, header/record CRCs, blob SHA-256, contiguous seq).
	vrep, err := VerifyRun(dataDir, runID)
	if err != nil || !vrep.WAL.OK || vrep.BlobsFailed != 0 {
		t.Fatalf("VerifyRun failed: rep=%+v err=%v", vrep, err)
	}

	// 2. Final status must be completed OR needs_attention with >= 1 call listed.
	switch res.State.Status {
	case state.StatusCompleted:
	case state.StatusNeedsAttention:
		if len(res.InDoubtCalls) == 0 {
			t.Fatalf("status is needs_attention with empty InDoubtCalls")
		}
	default:
		t.Fatalf("unexpected final status %q (want completed or needs_attention)", res.State.Status)
	}

	// 3. Replaying the log twice gives the exact same RunState.
	envs, err := LoadEnvelopes(dataDir, runID)
	if err != nil {
		t.Fatalf("LoadEnvelopes: %v", err)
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
		t.Fatalf("double fold produced different RunState")
	}

	// 4. Ledger invariant: at most 1 entry per idempotency_key, and EXACTLY 1
	//    if the log records a ledger_append call as succeeded (ToolCallFinished ok).
	ledgerCounts := make(map[string]int)
	rawLedger, lerr := os.ReadFile(ledgerPath)
	if lerr == nil {
		for _, line := range strings.Split(string(rawLedger), "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var rec struct {
				IdempotencyKey string `json:"idempotency_key"`
			}
			if err := json.Unmarshal([]byte(line), &rec); err != nil {
				// Ignore a torn trailing line only if missing newline; Split handles it.
				continue
			}
			ledgerCounts[rec.IdempotencyKey]++
			if ledgerCounts[rec.IdempotencyKey] > 1 {
				t.Fatalf("DUPLICATE ledger entry for key %s (%d entries)", rec.IdempotencyKey, ledgerCounts[rec.IdempotencyKey])
			}
		}
	}
	// Check raw newline termination for complete lines when checking exact count.
	completeLedgerCounts := make(map[string]int)
	if lerr == nil {
		if idx := strings.LastIndexByte(string(rawLedger), '\n'); idx >= 0 {
			for _, line := range strings.Split(string(rawLedger)[:idx], "\n") {
				if strings.TrimSpace(line) == "" {
					continue
				}
				var rec struct {
					IdempotencyKey string `json:"idempotency_key"`
				}
				if err := json.Unmarshal([]byte(line), &rec); err != nil {
					t.Fatalf("corrupt complete ledger line %q: %v", line, err)
				}
				completeLedgerCounts[rec.IdempotencyKey]++
			}
		}
	}
	for id, cs := range f1.Calls {
		if cs.ToolName == "ledger_append" && cs.Status == state.CallFinished && cs.ResultStatus == events.ToolStatusOK {
			if got := completeLedgerCounts[cs.IdempotencyKey]; got != 1 {
				t.Fatalf("ledger call %s succeeded in log, but complete ledger has %d entries (want exactly 1)", id, got)
			}
		}
	}

	// 5. AtMostOnce invariant: never > 1 execution, and EXACTLY 1 if the log
	//    records ToolCallFinished{Status: "ok"} for it.
	amoLines := readNonEmptyLines(t, amoPath)
	if len(amoLines) > 1 {
		t.Fatalf("AtMostOnce tool executed %d times (want <= 1): %v", len(amoLines), amoLines)
	}
	for id, cs := range f1.Calls {
		if cs.ToolName == "amo_effect" && cs.Status == state.CallFinished && cs.ResultStatus == events.ToolStatusOK {
			if len(amoLines) != 1 {
				t.Fatalf("AtMostOnce call %s succeeded in log, but counter file has %d entries (want exactly 1)", id, len(amoLines))
			}
		}
	}
}

func resolveAtMostOnceFromCounter(t *testing.T, dataDir, runID, callID, amoPath string) RunResult {
	t.Helper()
	// NEVER use ResolveRetry for an AtMostOnce call — decide succeeded/failed from counter file.
	lines := readNonEmptyLines(t, amoPath)
	decision := events.ResolveFailed
	if len(lines) == 1 {
		decision = events.ResolveSucceeded
	} else if len(lines) > 1 {
		t.Fatalf("AtMostOnce counter already > 1 before resolve: %d", len(lines))
	}
	res, err := Resolve(ResolveConfig{
		DataDir:      dataDir,
		RunID:        runID,
		CallID:       callID,
		Decision:     decision,
		ResultText:   "confirmed committed in counter file",
		ErrorMessage: "confirmed absent in counter file",
		SegmentBytes: 400,
	})
	if err != nil {
		t.Fatalf("resolve %s (%s): %v", callID, decision, err)
	}
	return res
}

func TestCrashMatrixRunResumeAndResolve(t *testing.T) {
	runFailpoints := []string{
		"mid_record_write",
		"after_segment_rotate_before_header_sync",
		"during_blob_write",
		"after_blob_write_before_event_append",
		"before_intent_sync",
		"after_intent_sync",
		"after_tool_execute_before_result_append",
		"after_result_append_before_sync",
		"after_llm_response_before_append",
	}

	for _, fp := range runFailpoints {
		t.Run("run/"+fp, func(t *testing.T) {
			root := t.TempDir()
			dataDir := filepath.Join(root, "data")
			workDir := filepath.Join(root, "work")
			ledgerPath := filepath.Join(root, "effects.ledger")
			amoPath := filepath.Join(root, "amo.count")
			runID := "run-crash-" + fp

			// Hit #4 writes a torn frame mid-run (after RunStarted + LLMRequested + LLMResponded).
			runCrashChild(t, map[string]string{
				"AGENTWAL_CRASH_ROLE":    "run",
				"AGENTWAL_FAILPOINT":     fp,
				"AGENTWAL_FAILPOINT_HIT": midRecordHit(fp),
				"AGENTWAL_CRASH_DATA":    dataDir,
				"AGENTWAL_CRASH_WORK":    workDir,
				"AGENTWAL_CRASH_LEDGER":  ledgerPath,
				"AGENTWAL_CRASH_AMO":     amoPath,
				"AGENTWAL_CRASH_RUNID":   runID,
			})

			// Recover via Resume using the remaining responses aligned to the current step.
			res := resumeCrashToEnd(t, dataDir, workDir, ledgerPath, amoPath, runID, crashProviderResponses())
			verifyCrashInvariants(t, dataDir, runID, ledgerPath, amoPath, res)
		})
	}

	// Extra check: mid_record_write on hit #1 (torn RunStarted) must be rejected by Resume with ErrNoRunStarted.
	t.Run("run/mid_record_write_on_run_started", func(t *testing.T) {
		root := t.TempDir()
		dataDir := filepath.Join(root, "data")
		workDir := filepath.Join(root, "work")
		ledgerPath := filepath.Join(root, "effects.ledger")
		amoPath := filepath.Join(root, "amo.count")
		runID := "run-crash-torn-start"

		runCrashChild(t, map[string]string{
			"AGENTWAL_CRASH_ROLE":    "run",
			"AGENTWAL_FAILPOINT":     "mid_record_write",
			"AGENTWAL_FAILPOINT_HIT": "1",
			"AGENTWAL_CRASH_DATA":    dataDir,
			"AGENTWAL_CRASH_WORK":    workDir,
			"AGENTWAL_CRASH_LEDGER":  ledgerPath,
			"AGENTWAL_CRASH_AMO":     amoPath,
			"AGENTWAL_CRASH_RUNID":   runID,
		})

		if _, err := Resume(context.Background(), ResumeConfig{
			DataDir:  dataDir,
			RunID:    runID,
			Provider: llm.NewScriptedProvider(),
			Tools:    crashRegistry(workDir, ledgerPath, amoPath),
		}); !errors.Is(err, ErrNoRunStarted) {
			t.Fatalf("Resume on torn RunStarted err = %v, want ErrNoRunStarted", err)
		}
	})

	// Resume failpoints: seed an in-doubt ledger_append + AtMostOnce run.
	resumeFailpoints := []string{
		"after_run_resumed_before_recover",
		"after_reconcile_before_result_append",
		"before_needs_attention_append",
		"after_needs_attention_append_before_return",
	}
	for _, fp := range resumeFailpoints {
		t.Run("resume/"+fp, func(t *testing.T) {
			root := t.TempDir()
			dataDir := filepath.Join(root, "data")
			workDir := filepath.Join(root, "work")
			ledgerPath := filepath.Join(root, "effects.ledger")
			amoPath := filepath.Join(root, "amo.count")
			runID := "run-resume-crash-" + fp

			seedInDoubtLedgerAndAMO(t, dataDir, runID, ledgerPath, amoPath)

			runCrashChild(t, map[string]string{
				"AGENTWAL_CRASH_ROLE":   "resume",
				"AGENTWAL_FAILPOINT":    fp,
				"AGENTWAL_CRASH_DATA":   dataDir,
				"AGENTWAL_CRASH_WORK":   workDir,
				"AGENTWAL_CRASH_LEDGER": ledgerPath,
				"AGENTWAL_CRASH_AMO":    amoPath,
				"AGENTWAL_CRASH_RUNID":  runID,
			})

			res := resumeCrashToEnd(t, dataDir, workDir, ledgerPath, amoPath, runID, seededFollowUpResponses())
			verifyCrashInvariants(t, dataDir, runID, ledgerPath, amoPath, res)
		})
	}

	// Resolve failpoints: seed a persisted run_needs_attention run with amo_effect in doubt.
	resolveFailpoints := []string{
		"before_resolve_append",
		"after_resolve_append_before_sync",
		"after_resolve_sync_before_return",
	}
	for _, fp := range resolveFailpoints {
		t.Run("resolve/"+fp, func(t *testing.T) {
			root := t.TempDir()
			dataDir := filepath.Join(root, "data")
			workDir := filepath.Join(root, "work")
			ledgerPath := filepath.Join(root, "effects.ledger")
			amoPath := filepath.Join(root, "amo.count")
			runID := "run-resolve-crash-" + fp

			seedPersistedNeedsAttention(t, dataDir, runID, amoPath, true)

			runCrashChild(t, map[string]string{
				"AGENTWAL_CRASH_ROLE":     "resolve",
				"AGENTWAL_FAILPOINT":      fp,
				"AGENTWAL_CRASH_DATA":     dataDir,
				"AGENTWAL_CRASH_WORK":     workDir,
				"AGENTWAL_CRASH_LEDGER":   ledgerPath,
				"AGENTWAL_CRASH_AMO":      amoPath,
				"AGENTWAL_CRASH_RUNID":    runID,
				"AGENTWAL_CRASH_CALLID":   "s1-c0",
				"AGENTWAL_CRASH_DECISION": events.ResolveSucceeded,
			})

			res := resumeCrashToEnd(t, dataDir, workDir, ledgerPath, amoPath, runID, seededFollowUpResponses())
			verifyCrashInvariants(t, dataDir, runID, ledgerPath, amoPath, res)
		})
	}
}

func midRecordHit(fp string) string {
	if fp == "mid_record_write" {
		return "4"
	}
	return "1"
}

func seededFollowUpResponses() []llm.Response {
	// Step 1 already contains amo_effect in the seeded log, so resume only needs end_turn.
	return []llm.Response{
		{Text: "seeded unused", StopReason: "end_turn"},
		{Text: "done after recovery", StopReason: "end_turn"},
	}
}

func resumeCrashToEnd(t *testing.T, dataDir, workDir, ledgerPath, amoPath, runID string, all []llm.Response) RunResult {
	t.Helper()
	reg := crashRegistry(workDir, ledgerPath, amoPath)
	noSleep := func(context.Context, time.Duration) error { return nil }

	for i := 0; i < 6; i++ {
		// Determine which scripted response matches the run's current step.
		envs, err := LoadEnvelopes(dataDir, runID)
		if err != nil && !errors.Is(err, ErrNoRunStarted) {
			// If torn tail caused ErrTornTail, Resume repairs it before folding.
			envs = nil
		}
		startIdx := 0
		if len(envs) > 0 {
			st, ferr := state.Fold(envs)
			if ferr == nil {
				if st.Status == state.StatusCompleted {
					return RunResult{RunID: runID, State: st}
				}
				startIdx = st.Step
				if st.PendingLLM != nil {
					startIdx = st.PendingLLM.Step - 1
				}
				if startIdx < 0 {
					startIdx = 0
				}
				if startIdx > len(all) {
					startIdx = len(all)
				}
			}
		}

		res, err := Resume(context.Background(), ResumeConfig{
			DataDir:              dataDir,
			RunID:                runID,
			SegmentBytes:         400,
			MaxReconcileAttempts: 2,
			Provider:             llm.NewScriptedProvider(all[startIdx:]...),
			Tools:                reg,
			Sleep:                noSleep,
		})
		if errors.Is(err, ErrNoRunStarted) {
			// Crash happened before RunStarted became durable; start fresh isn't needed—
			// verify nothing corrupt was left and return an empty check result via Run.
			_, rerr := Run(context.Background(), Config{
				DataDir:      dataDir,
				RunID:        runID + "-retry",
				Task:         "crash matrix scenario",
				Agent:        crashAgentConfig(),
				Limits:       events.Limits{MaxSteps: 10},
				SegmentBytes: 400,
				Provider:     crashProvider(),
				Tools:        reg,
				Sleep:        noSleep,
			})
			if rerr != nil {
				t.Fatalf("fresh run after pre-start crash: %v", rerr)
			}
			t.Fatalf("unexpected pre-RunStarted crash in crash matrix")
		}
		if err != nil {
			t.Fatalf("resume attempt %d failed: %v", i+1, err)
		}
		if res.State.Status == state.StatusCompleted {
			return res
		}
		if res.State.Status == state.StatusNeedsAttention {
			if len(res.InDoubtCalls) == 0 {
				t.Fatalf("needs_attention with no InDoubtCalls")
			}
			for _, id := range res.InDoubtCalls {
				cs := res.State.Calls[id]
				if cs != nil && cs.ToolName == "amo_effect" {
					resolveAtMostOnceFromCounter(t, dataDir, runID, id, amoPath)
				} else {
					t.Fatalf("unexpected unresolved non-AtMostOnce call %q", id)
				}
			}
			continue
		}
		return res
	}
	t.Fatalf("resume loop did not converge for %s", runID)
	return RunResult{}
}

func crashProviderResponses() []llm.Response {
	p := crashProvider()
	return []llm.Response{
		mustScriptResp(p),
		mustScriptResp(p),
		mustScriptResp(p),
	}
}

func mustScriptResp(p *llm.ScriptedProvider) llm.Response {
	r, err := p.Complete(context.Background(), llm.Request{})
	if err != nil {
		panic(err)
	}
	return r
}

func seedInDoubtLedgerAndAMO(t *testing.T, dataDir, runID, ledgerPath, amoPath string) {
	t.Helper()
	agentCfg := crashAgentConfig()
	cfgHash, _ := events.CanonicalHash(agentCfg)
	key0 := IdempotencyKey(runID, "s1-c0")
	key1 := IdempotencyKey(runID, "s1-c1")

	// Pre-commit ledger entry so Reconcile finds it.
	lt := tools.NewLedgerAppendTool(ledgerPath)
	if _, err := lt.Execute(context.Background(), tools.Call{
		CallID:         "s1-c0",
		Name:           "ledger_append",
		Args:           json.RawMessage(`{"entry":"pay-1"}`),
		IdempotencyKey: key0,
		Attempt:        1,
	}); err != nil {
		t.Fatalf("pre-commit ledger: %v", err)
	}
	// Pre-commit amo_effect once so counter has 1 entry.
	at := &crashAtMostOnceTool{counterPath: amoPath}
	if _, err := at.Execute(context.Background(), tools.Call{
		CallID:         "s1-c1",
		Name:           "amo_effect",
		Args:           json.RawMessage(`{"action":"once"}`),
		IdempotencyKey: key1,
		Attempt:        1,
	}); err != nil {
		t.Fatalf("pre-commit amo: %v", err)
	}

	seedRun(t, dataDir, runID, agentCfg,
		mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "resume crash", Config: agentCfg, ConfigHash: cfgHash}),
		mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
		mustEvent(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:        1,
			ResponseRef: events.InlineRef(`{"text":"calling"}`),
			StopReason:  "tool_use",
			ToolCalls: []events.RequestedToolCall{
				{CallID: "s1-c0", Position: 0, ToolName: "ledger_append", ArgsRef: events.InlineRef(`{"entry":"pay-1"}`)},
				{CallID: "s1-c1", Position: 1, ToolName: "amo_effect", ArgsRef: events.InlineRef(`{"action":"once"}`)},
			},
		}),
		mustEvent(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{
				{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "ledger_append", ArgsRef: events.InlineRef(`{"entry":"pay-1"}`), EffectClass: events.EffectReconcilable, IdempotencyKey: key0, Attempt: 1},
				{CallID: "s1-c1", Step: 1, Position: 1, ToolName: "amo_effect", ArgsRef: events.InlineRef(`{"action":"once"}`), EffectClass: events.EffectAtMostOnce, IdempotencyKey: key1, Attempt: 1},
			},
		}),
	)
}

func seedPersistedNeedsAttention(t *testing.T, dataDir, runID, amoPath string, committed bool) {
	t.Helper()
	agentCfg := crashAgentConfig()
	cfgHash, _ := events.CanonicalHash(agentCfg)
	key0 := IdempotencyKey(runID, "s1-c0")
	if committed {
		at := &crashAtMostOnceTool{counterPath: amoPath}
		if _, err := at.Execute(context.Background(), tools.Call{
			CallID:         "s1-c0",
			Name:           "amo_effect",
			Args:           json.RawMessage(`{"action":"once"}`),
			IdempotencyKey: key0,
			Attempt:        1,
		}); err != nil {
			t.Fatalf("pre-commit amo: %v", err)
		}
	}
	seedRun(t, dataDir, runID, agentCfg,
		mustEvent(t, 1, events.RunStarted, events.RunStartedPayload{Task: "resolve crash", Config: agentCfg, ConfigHash: cfgHash}),
		mustEvent(t, 2, events.LLMRequested, events.LLMRequestedPayload{Step: 1, RequestHash: "r1", RequestRef: events.InlineRef(`{}`)}),
		mustEvent(t, 3, events.LLMResponded, events.LLMRespondedPayload{
			Step:        1,
			ResponseRef: events.InlineRef(`{"text":"calling"}`),
			StopReason:  "tool_use",
			ToolCalls:   []events.RequestedToolCall{{CallID: "s1-c0", Position: 0, ToolName: "amo_effect", ArgsRef: events.InlineRef(`{"action":"once"}`)}},
		}),
		mustEvent(t, 4, events.ToolCallIntended, events.ToolCallIntendedPayload{
			Calls: []events.ToolCallIntent{
				{CallID: "s1-c0", Step: 1, Position: 0, ToolName: "amo_effect", ArgsRef: events.InlineRef(`{"action":"once"}`), EffectClass: events.EffectAtMostOnce, IdempotencyKey: key0, Attempt: 1},
			},
		}),
		mustEvent(t, 5, events.RunNeedsAttention, events.RunNeedsAttentionPayload{
			CallIDs: []string{"s1-c0"},
			Reason:  "at_most_once call in doubt",
		}),
	)
}
