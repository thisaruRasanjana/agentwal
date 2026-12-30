package tools

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

func TestLedgerAppendReconcileAndTornLastLineRepair(t *testing.T) {
	ledgerPath := filepath.Join(t.TempDir(), "effects.ledger")
	tool := NewLedgerAppendTool(ledgerPath)

	if tool.Spec().EffectClass != events.EffectReconcilable {
		t.Fatalf("effect class = %q, want reconcilable", tool.Spec().EffectClass)
	}
	rec, ok := tool.(Reconciler)
	if !ok {
		t.Fatalf("ledger_append must implement Reconciler")
	}

	// Missing ledger file: Reconcile returns found=false without error.
	_, found, err := rec.Reconcile(context.Background(), Call{IdempotencyKey: "k1"})
	if err != nil || found {
		t.Fatalf("reconcile missing file = (%v, %v), want (false, nil)", found, err)
	}

	// Execute appends one complete newline-terminated line.
	res1, err := tool.Execute(context.Background(), Call{
		CallID:         "s1-c0",
		Name:           "ledger_append",
		Args:           json.RawMessage(`{"entry":"charge-1"}`),
		IdempotencyKey: "k1",
		Attempt:        1,
	})
	if err != nil || res1.IsError {
		t.Fatalf("execute k1 failed: res=%+v err=%v", res1, err)
	}

	// Re-executing same key must NOT duplicate line.
	resDup, err := tool.Execute(context.Background(), Call{
		CallID:         "s1-c0",
		Name:           "ledger_append",
		Args:           json.RawMessage(`{"entry":"charge-1"}`),
		IdempotencyKey: "k1",
		Attempt:        2,
	})
	if err != nil || resDup.IsError {
		t.Fatalf("duplicate execute k1 failed: res=%+v err=%v", resDup, err)
	}

	// Simulate a torn last line (NO trailing newline) containing key k2.
	f, err := os.OpenFile(ledgerPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open raw ledger: %v", err)
	}
	if _, err := f.WriteString(`{"idempotency_key":"k2","entry":"partial`); err != nil {
		_ = f.Close()
		t.Fatalf("write torn line: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close raw ledger: %v", err)
	}

	// Reconcile MUST ignore the torn line (only complete newline-terminated records count).
	if _, found, err := rec.Reconcile(context.Background(), Call{IdempotencyKey: "k2"}); err != nil || found {
		t.Fatalf("reconcile torn line k2 = (%v, %v), want (false, nil)", found, err)
	}
	if _, found, err := rec.Reconcile(context.Background(), Call{IdempotencyKey: "k1"}); err != nil || !found {
		t.Fatalf("reconcile complete line k1 = (%v, %v), want (true, nil)", found, err)
	}

	// Execute k3 MUST repair the torn last line before appending k3.
	if _, err := tool.Execute(context.Background(), Call{
		CallID:         "s1-c2",
		Name:           "ledger_append",
		Args:           json.RawMessage(`{"entry":"charge-3"}`),
		IdempotencyKey: "k3",
		Attempt:        1,
	}); err != nil {
		t.Fatalf("execute k3 after torn line: %v", err)
	}

	raw, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatalf("read ledger: %v", err)
	}
	if !strings.HasSuffix(string(raw), "\n") {
		t.Fatalf("ledger does not end with newline: %q", raw)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected exactly 2 complete lines (k1, k3), got %d:\n%s", len(lines), raw)
	}
	if !strings.Contains(lines[0], `"k1"`) || !strings.Contains(lines[1], `"k3"`) {
		t.Fatalf("unexpected ledger lines:\n%s", raw)
	}
}

func TestLedgerAppendConcurrentFileLockSafety(t *testing.T) {
	ledgerPath := filepath.Join(t.TempDir(), "concurrent.ledger")
	const n = 20
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(idx int) {
			defer wg.Done()
			tool := NewLedgerAppendTool(ledgerPath)
			key := "key-" + string(rune('a'+(idx%20)))
			args, _ := json.Marshal(map[string]int{"i": idx})
			if _, err := tool.Execute(context.Background(), Call{
				CallID:         key,
				Name:           "ledger_append",
				Args:           args,
				IdempotencyKey: key,
				Attempt:        1,
			}); err != nil {
				t.Errorf("concurrent execute %d: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()

	raw, err := os.ReadFile(ledgerPath)
	if err != nil {
		t.Fatalf("read ledger: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
	if len(lines) != n {
		t.Fatalf("got %d lines, want %d:\n%s", len(lines), n, raw)
	}
	for i, line := range lines {
		if !json.Valid([]byte(line)) {
			t.Fatalf("line %d is invalid JSON: %q", i, line)
		}
	}
}
