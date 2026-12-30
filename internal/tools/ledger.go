package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

type ledgerRecord struct {
	IdempotencyKey string          `json:"idempotency_key"`
	CallID         string          `json:"call_id,omitempty"`
	Args           json.RawMessage `json:"args,omitempty"`
}

type ledgerAppendTool struct {
	path string
}

// NewLedgerAppendTool returns the built-in Reconcilable effects-ledger tool.
// It uses flock on the ledger file, counts only complete newline-terminated
// JSON records, and repairs a torn trailing line before appending.
func NewLedgerAppendTool(path string) Tool {
	return &ledgerAppendTool{path: path}
}

func (l *ledgerAppendTool) Spec() Spec {
	return Spec{
		Name:        "ledger_append",
		Description: "Append an idempotency-keyed entry to a local effects ledger.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"entry":{"type":"string"}}}`),
		EffectClass: events.EffectReconcilable,
	}
}

func (l *ledgerAppendTool) Execute(_ context.Context, call Call) (res Result, err error) {
	if call.IdempotencyKey == "" {
		return errorResult("ledger_append requires idempotency_key"), nil
	}
	dir := filepath.Dir(l.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return Result{}, err
	}

	_, statErr := os.Stat(l.path)
	created := errors.Is(statErr, os.ErrNotExist)

	f, err := os.OpenFile(l.path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return Result{}, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		closeErr := f.Close()
		return Result{}, errors.Join(err, closeErr)
	}
	defer func() {
		unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		closeErr := f.Close()
		if err == nil {
			err = errors.Join(unlockErr, closeErr)
		}
	}()

	raw, err := io.ReadAll(f)
	if err != nil {
		return Result{}, err
	}
	completeEnd, lines := completeLines(raw)

	// Repair a torn trailing line (missing newline terminator) before appending.
	if completeEnd < int64(len(raw)) {
		if err := f.Truncate(completeEnd); err != nil {
			return Result{}, err
		}
		if err := f.Sync(); err != nil {
			return Result{}, err
		}
	}

	// Deduplicate against already-complete lines.
	if rec, found, err := findLedgerKey(lines, call.IdempotencyKey); err != nil {
		return Result{}, err
	} else if found {
		out, err := json.Marshal(map[string]any{
			"idempotency_key": rec.IdempotencyKey,
			"deduplicated":    true,
		})
		if err != nil {
			return Result{}, err
		}
		return Result{Content: out}, nil
	}

	args := call.Args
	if len(args) == 0 {
		args = json.RawMessage(`{}`)
	}
	entryBytes, err := json.Marshal(ledgerRecord{
		IdempotencyKey: call.IdempotencyKey,
		CallID:         call.CallID,
		Args:           args,
	})
	if err != nil {
		return Result{}, err
	}
	entryBytes = append(entryBytes, '\n')

	if _, err := f.Seek(completeEnd, io.SeekStart); err != nil {
		return Result{}, err
	}
	if err := writeAll(f, entryBytes); err != nil {
		return Result{}, err
	}
	if err := f.Sync(); err != nil {
		return Result{}, err
	}
	if created {
		if err := syncDir(dir); err != nil {
			return Result{}, err
		}
	}

	out, err := json.Marshal(map[string]any{
		"idempotency_key": call.IdempotencyKey,
		"appended":        true,
	})
	if err != nil {
		return Result{}, err
	}
	return Result{Content: out}, nil
}

// Reconcile scans only complete newline-terminated records under a shared file lock.
func (l *ledgerAppendTool) Reconcile(_ context.Context, call Call) (res Result, found bool, err error) {
	if call.IdempotencyKey == "" {
		return Result{}, false, nil
	}
	f, err := os.OpenFile(l.path, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Result{}, false, nil
		}
		return Result{}, false, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH); err != nil {
		closeErr := f.Close()
		return Result{}, false, errors.Join(err, closeErr)
	}
	defer func() {
		unlockErr := syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		closeErr := f.Close()
		if err == nil {
			err = errors.Join(unlockErr, closeErr)
		}
	}()

	raw, err := io.ReadAll(f)
	if err != nil {
		return Result{}, false, err
	}
	_, lines := completeLines(raw)
	rec, ok, err := findLedgerKey(lines, call.IdempotencyKey)
	if err != nil || !ok {
		return Result{}, ok, err
	}
	out, err := json.Marshal(map[string]any{
		"idempotency_key": rec.IdempotencyKey,
		"reconciled":      true,
	})
	if err != nil {
		return Result{}, false, err
	}
	return Result{Content: out}, true, nil
}

// completeLines returns the byte offset immediately after the final '\n' and
// slices for every complete newline-terminated line. Any trailing partial line
// without '\n' is excluded.
func completeLines(raw []byte) (int64, [][]byte) {
	lastNL := bytes.LastIndexByte(raw, '\n')
	if lastNL < 0 {
		return 0, nil
	}
	complete := raw[:lastNL]
	return int64(lastNL + 1), bytes.Split(complete, []byte{'\n'})
}

func findLedgerKey(lines [][]byte, key string) (ledgerRecord, bool, error) {
	for _, line := range lines {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var rec ledgerRecord
		if err := json.Unmarshal(line, &rec); err != nil {
			return ledgerRecord{}, false, err
		}
		if rec.IdempotencyKey == key {
			return rec, true, nil
		}
	}
	return ledgerRecord{}, false, nil
}
