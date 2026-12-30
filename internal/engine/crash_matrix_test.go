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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/eventlog"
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
		_, err := Run(context.Background(), Config{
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
		if err != nil {
			t.Fatalf("child Run error: %v", err)
		}
	case "resume":
		_, err := Resume(context.Background(), ResumeConfig{
			DataDir:              dataDir,
			RunID:                runID,
			SegmentBytes:         400,
			MaxReconcileAttempts: 2,
			Provider:             crashProvider(),
			Tools:                reg,
			Sleep:                noSleep,
		})
		if err != nil {
			t.Fatalf("child Resume error: %v", err)
		}
	case "resolve":
		_, err := Resolve(ResolveConfig{
			DataDir:      dataDir,
			RunID:        runID,
			CallID:       os.Getenv("AGENTWAL_CRASH_CALLID"),
			Decision:     os.Getenv("AGENTWAL_CRASH_DECISION"),
			ResultText:   "resolved succeeded from counter file",
			ErrorMessage: "resolved failed from counter file",
			SegmentBytes: 400,
		})
		if err != nil {
			t.Fatalf("child Resolve error: %v", err)
		}
	default:
		t.Fatalf("unknown role %q", role)
	}
}

// runCrashChild returns true if the child exited with failpoint.ExitCode (137),
// false if it exited 0 normally, and fails the test on any other exit code.
func runCrashChild(t *testing.T, env map[string]string) bool {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashSubprocessHelper$")
	cmd.Env = append([]string{}, os.Environ()...)
	for k, v := range env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.CombinedOutput()
	if err == nil {
		return false
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && exitErr.ExitCode() == failpoint.ExitCode {
		return true
	}
	t.Fatalf("child exited with %v (want 0 or %d) for failpoint %q hit %s\noutput:\n%s",
		err, failpoint.ExitCode, env["AGENTWAL_FAILPOINT"], env["AGENTWAL_FAILPOINT_HIT"], out)
	return false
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

	// 3. Replaying the log must match the exact RunState returned by Resume.
	envs, err := LoadEnvelopes(dataDir, runID)
	if err != nil {
		t.Fatalf("LoadEnvelopes: %v", err)
	}
	replayed, err := state.Fold(envs)
	if err != nil {
		t.Fatalf("replay fold: %v", err)
	}
	if !reflect.DeepEqual(replayed, res.State) {
		t.Fatalf("replayed state != returned Resume state:\nreplayed: %+v\nreturned: %+v", replayed, res.State)
	}

	// 4. Ledger invariant: at most 1 entry per idempotency_key, and EXACTLY 1
	//    if the log records a ledger_append call as succeeded (ToolCallFinished ok).
	completeLedgerCounts := make(map[string]int)
	rawLedger, lerr := os.ReadFile(ledgerPath)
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
				if completeLedgerCounts[rec.IdempotencyKey] > 1 {
					t.Fatalf("DUPLICATE ledger entry for key %s (%d entries)", rec.IdempotencyKey, completeLedgerCounts[rec.IdempotencyKey])
				}
			}
		}
	}
	for id, cs := range replayed.Calls {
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
	for id, cs := range replayed.Calls {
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
	const maxHits = 100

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
			hits := 0
			for hit := 1; hit <= maxHits; hit++ {
				root := t.TempDir()
				dataDir := filepath.Join(root, "data")
				workDir := filepath.Join(root, "work")
				ledgerPath := filepath.Join(root, "effects.ledger")
				amoPath := filepath.Join(root, "amo.count")
				runID := fmt.Sprintf("run-crash-%s-%d", fp, hit)

				crashed := runCrashChild(t, map[string]string{
					"AGENTWAL_CRASH_ROLE":    "run",
					"AGENTWAL_FAILPOINT":     fp,
					"AGENTWAL_FAILPOINT_HIT": strconv.Itoa(hit),
					"AGENTWAL_CRASH_DATA":    dataDir,
					"AGENTWAL_CRASH_WORK":    workDir,
					"AGENTWAL_CRASH_LEDGER":  ledgerPath,
					"AGENTWAL_CRASH_AMO":     amoPath,
					"AGENTWAL_CRASH_RUNID":   runID,
				})
				if !crashed {
					if hits == 0 {
						t.Fatalf("failpoint run/%s never fired (0 hits)", fp)
					}
					t.Logf("run/%s: fired %d time(s)", fp, hits)
					return
				}
				hits++

				res, noStart := resumeCrashToEnd(t, dataDir, workDir, ledgerPath, amoPath, runID, crashProviderResponses())
				if noStart {
					// Torn RunStarted (hit #1 of mid_record_write): verify nothing committed.
					if fp != "mid_record_write" || hit != 1 {
						t.Fatalf("unexpected ErrNoRunStarted at %s hit %d", fp, hit)
					}
					if len(readNonEmptyLines(t, ledgerPath)) != 0 || len(readNonEmptyLines(t, amoPath)) != 0 {
						t.Fatalf("unexpected side effects after torn RunStarted")
					}
					continue
				}
				verifyCrashInvariants(t, dataDir, runID, ledgerPath, amoPath, res)
			}
			t.Fatalf("run/%s exceeded maxHits=%d", fp, maxHits)
		})
	}

	resumeFailpoints := []string{
		"after_run_resumed_before_recover",
		"after_reconcile_before_result_append",
		"before_needs_attention_append",
		"after_needs_attention_append_before_return",
	}
	for _, fp := range resumeFailpoints {
		t.Run("resume/"+fp, func(t *testing.T) {
			hits := 0
			for hit := 1; hit <= maxHits; hit++ {
				root := t.TempDir()
				dataDir := filepath.Join(root, "data")
				workDir := filepath.Join(root, "work")
				ledgerPath := filepath.Join(root, "effects.ledger")
				amoPath := filepath.Join(root, "amo.count")
				runID := fmt.Sprintf("run-resume-crash-%s-%d", fp, hit)

				seedInDoubtLedgerAndAMO(t, dataDir, runID, ledgerPath, amoPath)

				crashed := runCrashChild(t, map[string]string{
					"AGENTWAL_CRASH_ROLE":    "resume",
					"AGENTWAL_FAILPOINT":     fp,
					"AGENTWAL_FAILPOINT_HIT": strconv.Itoa(hit),
					"AGENTWAL_CRASH_DATA":    dataDir,
					"AGENTWAL_CRASH_WORK":    workDir,
					"AGENTWAL_CRASH_LEDGER":  ledgerPath,
					"AGENTWAL_CRASH_AMO":     amoPath,
					"AGENTWAL_CRASH_RUNID":   runID,
				})
				if !crashed {
					if hits == 0 {
						t.Fatalf("failpoint resume/%s never fired (0 hits)", fp)
					}
					t.Logf("resume/%s: fired %d time(s)", fp, hits)
					return
				}
				hits++

				res, noStart := resumeCrashToEnd(t, dataDir, workDir, ledgerPath, amoPath, runID, seededFollowUpResponses())
				if noStart {
					t.Fatalf("unexpected ErrNoRunStarted at resume/%s hit %d", fp, hit)
				}
				verifyCrashInvariants(t, dataDir, runID, ledgerPath, amoPath, res)
			}
			t.Fatalf("resume/%s exceeded maxHits=%d", fp, maxHits)
		})
	}

	resolveFailpoints := []string{
		"before_resolve_append",
		"after_resolve_append_before_sync",
		"after_resolve_sync_before_return",
	}
	for _, fp := range resolveFailpoints {
		t.Run("resolve/"+fp, func(t *testing.T) {
			hits := 0
			for hit := 1; hit <= maxHits; hit++ {
				root := t.TempDir()
				dataDir := filepath.Join(root, "data")
				workDir := filepath.Join(root, "work")
				ledgerPath := filepath.Join(root, "effects.ledger")
				amoPath := filepath.Join(root, "amo.count")
				runID := fmt.Sprintf("run-resolve-crash-%s-%d", fp, hit)

				seedPersistedNeedsAttention(t, dataDir, runID, amoPath, true)

				crashed := runCrashChild(t, map[string]string{
					"AGENTWAL_CRASH_ROLE":     "resolve",
					"AGENTWAL_FAILPOINT":      fp,
					"AGENTWAL_FAILPOINT_HIT":  strconv.Itoa(hit),
					"AGENTWAL_CRASH_DATA":     dataDir,
					"AGENTWAL_CRASH_WORK":     workDir,
					"AGENTWAL_CRASH_LEDGER":   ledgerPath,
					"AGENTWAL_CRASH_AMO":      amoPath,
					"AGENTWAL_CRASH_RUNID":    runID,
					"AGENTWAL_CRASH_CALLID":   "s1-c0",
					"AGENTWAL_CRASH_DECISION": events.ResolveSucceeded,
				})
				if !crashed {
					if hits == 0 {
						t.Fatalf("failpoint resolve/%s never fired (0 hits)", fp)
					}
					t.Logf("resolve/%s: fired %d time(s)", fp, hits)
					return
				}
				hits++

				res, noStart := resumeCrashToEnd(t, dataDir, workDir, ledgerPath, amoPath, runID, seededFollowUpResponses())
				if noStart {
					t.Fatalf("unexpected ErrNoRunStarted at resolve/%s hit %d", fp, hit)
				}
				verifyCrashInvariants(t, dataDir, runID, ledgerPath, amoPath, res)
			}
			t.Fatalf("resolve/%s exceeded maxHits=%d", fp, maxHits)
		})
	}
}

// repairTornTailIfNeeded repairs a torn tail or incomplete trailing segment
// header via eventlog.Open before reading envelopes. Any non-torn-tail error
// fails the test loudly.
func repairTornTailIfNeeded(t *testing.T, dataDir, runID string) []events.Envelope {
	t.Helper()
	envs, err := LoadEnvelopes(dataDir, runID)
	if err == nil {
		return envs
	}
	if !errors.Is(err, eventlog.ErrTornTail) {
		t.Fatalf("LoadEnvelopes failed with non-torn-tail error: %v", err)
	}
	// Repair torn tail using eventlog.Open, then close and reload cleanly.
	wal, oerr := eventlog.Open(runDir(dataDir, runID), eventlog.Options{
		RunID:        runID,
		SegmentBytes: 400,
		SyncMode:     eventlog.SyncAlways,
	})
	if oerr != nil {
		t.Fatalf("eventlog.Open repair failed: %v", oerr)
	}
	if cerr := wal.Close(); cerr != nil {
		t.Fatalf("close after repair failed: %v", cerr)
	}
	repaired, rerr := LoadEnvelopes(dataDir, runID)
	if rerr != nil {
		t.Fatalf("LoadEnvelopes after tail repair failed: %v", rerr)
	}
	return repaired
}

func resumeCrashToEnd(t *testing.T, dataDir, workDir, ledgerPath, amoPath, runID string, all []llm.Response) (RunResult, bool) {
	t.Helper()
	reg := crashRegistry(workDir, ledgerPath, amoPath)
	noSleep := func(context.Context, time.Duration) error { return nil }

	for i := 0; i < 6; i++ {
		envs := repairTornTailIfNeeded(t, dataDir, runID)
		if len(envs) == 0 || envs[0].Type != events.RunStarted {
			// Confirm Resume explicitly rejects a log with no run_started.
			if _, err := Resume(context.Background(), ResumeConfig{
				DataDir:      dataDir,
				RunID:        runID,
				SegmentBytes: 400,
				Provider:     llm.NewScriptedProvider(),
				Tools:        reg,
				Sleep:        noSleep,
			}); !errors.Is(err, ErrNoRunStarted) {
				t.Fatalf("expected ErrNoRunStarted on empty/no-start log, got %v", err)
			}
			return RunResult{}, true
		}

		st, ferr := state.Fold(envs)
		if ferr != nil {
			t.Fatalf("state.Fold failed: %v", ferr)
		}
		if st.Status == state.StatusCompleted {
			return RunResult{RunID: runID, State: st}, false
		}
		startIdx := st.Step
		if st.PendingLLM != nil {
			startIdx = st.PendingLLM.Step - 1
		}
		if startIdx < 0 {
			startIdx = 0
		}
		if startIdx > len(all) {
			startIdx = len(all)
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
		if err != nil {
			t.Fatalf("resume attempt %d failed: %v", i+1, err)
		}
		if res.State.Status == state.StatusCompleted {
			return res, false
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
		return res, false
	}
	t.Fatalf("resume loop did not converge for %s", runID)
	return RunResult{}, false
}

func crashProviderResponses() []llm.Response {
	p := crashProvider()
	return []llm.Response{
		mustScriptResp(p),
		mustScriptResp(p),
		mustScriptResp(p),
	}
}

func seededFollowUpResponses() []llm.Response {
	// Step 1 already contains amo_effect in the seeded log, so resume only needs end_turn.
	return []llm.Response{
		{Text: "seeded unused", StopReason: "end_turn"},
		{Text: "done after recovery", StopReason: "end_turn"},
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
