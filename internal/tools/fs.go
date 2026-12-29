package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

const defaultMaxReadBytes = 1 << 20 // 1 MiB

type fsReadTool struct {
	workDir  string
	maxBytes int64
}

// NewFSReadTool returns a Pure file-reading tool strictly confined to workDir.
func NewFSReadTool(workDir string) Tool {
	return &fsReadTool{workDir: workDir, maxBytes: defaultMaxReadBytes}
}

func (t *fsReadTool) Spec() Spec {
	return Spec{
		Name:        "fs_read",
		Description: "Read a UTF-8 file relative to the working directory.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}`),
		EffectClass: events.EffectPure,
	}
}

func (t *fsReadTool) Execute(_ context.Context, call Call) (Result, error) {
	var args struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(call.Args, &args); err != nil {
		return errorResult(fmt.Sprintf("invalid fs_read args: %v", err)), nil
	}
	target, err := resolveConfinedPath(t.workDir, args.Path, true)
	if err != nil {
		return errorResult(err.Error()), nil
	}
	f, err := os.Open(target)
	if err != nil {
		return errorResult(err.Error()), nil
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(io.LimitReader(f, t.maxBytes+1))
	if err != nil {
		return errorResult(err.Error()), nil
	}
	if int64(len(data)) > t.maxBytes {
		return errorResult(fmt.Sprintf("file exceeds max read size of %d bytes", t.maxBytes)), nil
	}
	out, err := json.Marshal(map[string]string{"path": args.Path, "content": string(data)})
	if err != nil {
		return Result{}, err
	}
	return Result{Content: out}, nil
}

type fsWriteTool struct {
	workDir string
}

// NewFSWriteTool returns an Idempotent file-writing tool strictly confined to workDir.
// Under parallel execution, concurrent writes to the same path must be serialized
// or ordered so recovery cannot regress a later write.
func NewFSWriteTool(workDir string) Tool {
	return &fsWriteTool{workDir: workDir}
}

func (t *fsWriteTool) Spec() Spec {
	return Spec{
		Name:        "fs_write",
		Description: "Atomically write a file relative to the working directory.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"content":{"type":"string"}},"required":["path","content"]}`),
		EffectClass: events.EffectIdempotent,
	}
}

func (t *fsWriteTool) Execute(_ context.Context, call Call) (Result, error) {
	var args struct {
		Path    string `json:"path"`
		Content string `json:"content"`
	}
	if err := json.Unmarshal(call.Args, &args); err != nil {
		return errorResult(fmt.Sprintf("invalid fs_write args: %v", err)), nil
	}
	target, err := resolveConfinedPath(t.workDir, args.Path, false)
	if err != nil {
		return errorResult(err.Error()), nil
	}
	parent := filepath.Dir(target)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return errorResult(err.Error()), nil
	}
	// Re-check symlink containment after MkdirAll.
	realParent, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return errorResult(err.Error()), nil
	}
	realWork, err := canonicalWorkDir(t.workDir)
	if err != nil {
		return errorResult(err.Error()), nil
	}
	if !isWithin(realWork, realParent) {
		return errorResult("path escapes working directory"), nil
	}

	tmp, err := os.CreateTemp(realParent, ".agentwal-write-*")
	if err != nil {
		return errorResult(err.Error()), nil
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	data := []byte(args.Content)
	if err := writeAll(tmp, data); err != nil {
		closeErr := tmp.Close()
		return Result{}, errors.Join(err, closeErr)
	}
	if err := tmp.Sync(); err != nil {
		closeErr := tmp.Close()
		return Result{}, errors.Join(err, closeErr)
	}
	if err := tmp.Close(); err != nil {
		return Result{}, err
	}
	dst := filepath.Join(realParent, filepath.Base(target))
	if err := os.Rename(tmpPath, dst); err != nil {
		return Result{}, err
	}
	cleanup = false

	if err := syncDir(realParent); err != nil {
		return Result{}, err
	}
	out, err := json.Marshal(map[string]any{"path": args.Path, "bytes": len(data)})
	if err != nil {
		return Result{}, err
	}
	return Result{Content: out}, nil
}

func canonicalWorkDir(workDir string) (string, error) {
	abs, err := filepath.Abs(workDir)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

func resolveConfinedPath(workDir, rel string, mustExist bool) (string, error) {
	if rel == "" {
		return "", errors.New("empty path")
	}
	if filepath.IsAbs(rel) {
		return "", errors.New("absolute paths are not allowed")
	}
	realWork, err := canonicalWorkDir(workDir)
	if err != nil {
		return "", err
	}
	cleaned := filepath.Clean(rel)
	joined := filepath.Join(realWork, cleaned)
	if !isWithin(realWork, joined) {
		return "", errors.New("path escapes working directory")
	}

	if mustExist {
		realTarget, err := filepath.EvalSymlinks(joined)
		if err != nil {
			return "", err
		}
		if !isWithin(realWork, realTarget) {
			return "", errors.New("path escapes working directory via symlink")
		}
		return realTarget, nil
	}

	// For writes: if the target already exists (e.g. a symlink), verify its resolved target.
	if _, err := os.Lstat(joined); err == nil {
		realTarget, err := filepath.EvalSymlinks(joined)
		if err != nil {
			return "", err
		}
		if !isWithin(realWork, realTarget) {
			return "", errors.New("path escapes working directory via symlink")
		}
		return realTarget, nil
	}

	// Otherwise walk up to the deepest existing ancestor and verify containment.
	cur := filepath.Dir(joined)
	for {
		if _, err := os.Lstat(cur); err == nil {
			realCur, err := filepath.EvalSymlinks(cur)
			if err != nil {
				return "", err
			}
			if !isWithin(realWork, realCur) {
				return "", errors.New("path escapes working directory via symlink")
			}
			break
		}
		next := filepath.Dir(cur)
		if next == cur {
			break
		}
		cur = next
	}
	return joined, nil
}

func isWithin(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

func writeAll(f *os.File, p []byte) error {
	for len(p) > 0 {
		n, err := f.Write(p)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return errors.Join(syncErr, closeErr)
	}
	return closeErr
}
