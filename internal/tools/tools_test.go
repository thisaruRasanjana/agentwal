package tools

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

type undeclaredTool struct{}

func (undeclaredTool) Spec() Spec { return Spec{Name: "mystery"} }
func (undeclaredTool) Execute(context.Context, Call) (Result, error) {
	return Result{Content: json.RawMessage(`"ok"`)}, nil
}

func TestRegistryDefaultsUnknownEffectClassToAtMostOnce(t *testing.T) {
	reg := NewRegistry()
	if err := reg.Register(undeclaredTool{}); err != nil {
		t.Fatalf("register: %v", err)
	}
	if got := reg.EffectClass("mystery"); got != events.EffectAtMostOnce {
		t.Fatalf("undeclared effect class = %q, want %q", got, events.EffectAtMostOnce)
	}
	if got := reg.EffectClass("missing"); got != events.EffectAtMostOnce {
		t.Fatalf("missing tool effect class = %q, want %q", got, events.EffectAtMostOnce)
	}
}

func TestCalcTool(t *testing.T) {
	calc := NewCalcTool()
	if calc.Spec().EffectClass != events.EffectPure {
		t.Fatalf("calc effect class = %q, want pure", calc.Spec().EffectClass)
	}

	cases := []struct {
		expr    string
		want    string
		wantErr bool
	}{
		{"1 + 2 * 3", "7", false},
		{"(1 + 2) * 3", "9", false},
		{"-5 + 12 / 4", "-2", false},
		{"10 % 3", "1", false},
		{"2.5 * 4", "10", false},
		{"1 / 0", "", true},
		{"2 +", "", true},
		{"os.Exit(1)", "", true},
	}
	for _, tc := range cases {
		args, _ := json.Marshal(map[string]string{"expr": tc.expr})
		res, err := calc.Execute(context.Background(), Call{Name: "calc", Args: args})
		if err != nil {
			t.Fatalf("calc(%q) unexpected error: %v", tc.expr, err)
		}
		if tc.wantErr {
			if !res.IsError {
				t.Fatalf("calc(%q) expected error result, got %s", tc.expr, res.Content)
			}
			continue
		}
		if res.IsError {
			t.Fatalf("calc(%q) failed: %s", tc.expr, res.Content)
		}
		var out struct {
			Value string `json:"value"`
		}
		if err := json.Unmarshal(res.Content, &out); err != nil {
			t.Fatalf("unmarshal %s: %v", res.Content, err)
		}
		if out.Value != tc.want {
			t.Fatalf("calc(%q) = %q, want %q", tc.expr, out.Value, tc.want)
		}
	}
}

func TestFSReadWriteConfinementAndSymlinkEscape(t *testing.T) {
	workDir := t.TempDir()
	outsideDir := t.TempDir()
	secretPath := filepath.Join(outsideDir, "secret.txt")
	if err := os.WriteFile(secretPath, []byte("top-secret"), 0o644); err != nil {
		t.Fatalf("write secret: %v", err)
	}
	linkPath := filepath.Join(workDir, "escape.txt")
	if err := os.Symlink(secretPath, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	writer := NewFSWriteTool(workDir)
	reader := NewFSReadTool(workDir)

	if writer.Spec().EffectClass != events.EffectIdempotent {
		t.Fatalf("fs_write effect class = %q, want idempotent", writer.Spec().EffectClass)
	}
	if reader.Spec().EffectClass != events.EffectPure {
		t.Fatalf("fs_read effect class = %q, want pure", reader.Spec().EffectClass)
	}

	// Normal write + read inside workDir succeeds.
	wArgs, _ := json.Marshal(map[string]string{"path": "sub/hello.txt", "content": "hello wal"})
	wRes, err := writer.Execute(context.Background(), Call{Name: "fs_write", Args: wArgs})
	if err != nil || wRes.IsError {
		t.Fatalf("write inside workdir failed: res=%+v err=%v", wRes, err)
	}
	rArgs, _ := json.Marshal(map[string]string{"path": "sub/hello.txt"})
	rRes, err := reader.Execute(context.Background(), Call{Name: "fs_read", Args: rArgs})
	if err != nil || rRes.IsError {
		t.Fatalf("read inside workdir failed: res=%+v err=%v", rRes, err)
	}
	var readOut struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal(rRes.Content, &readOut); err != nil {
		t.Fatalf("unmarshal read out: %v", err)
	}
	if readOut.Content != "hello wal" {
		t.Fatalf("read content = %q, want %q", readOut.Content, "hello wal")
	}

	// Escape via ../ and via symlink must be rejected.
	for _, bad := range []string{"../escape", "/etc/passwd", "escape.txt"} {
		argsR, _ := json.Marshal(map[string]string{"path": bad})
		resR, err := reader.Execute(context.Background(), Call{Name: "fs_read", Args: argsR})
		if err != nil || !resR.IsError {
			t.Fatalf("fs_read(%q) should fail closed, got res=%+v err=%v", bad, resR, err)
		}
		argsW, _ := json.Marshal(map[string]string{"path": bad, "content": "pwn"})
		resW, err := writer.Execute(context.Background(), Call{Name: "fs_write", Args: argsW})
		if err != nil || !resW.IsError {
			t.Fatalf("fs_write(%q) should fail closed, got res=%+v err=%v", bad, resW, err)
		}
	}
}
