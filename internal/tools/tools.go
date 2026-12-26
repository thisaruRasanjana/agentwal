package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

// Spec describes a tool's contract and crash-recovery effect class.
type Spec struct {
	Name        string
	Description string
	InputSchema json.RawMessage
	EffectClass events.EffectClass
	Timeout     time.Duration
	MaxAttempts int
}

// Call carries inputs for a single tool execution attempt.
type Call struct {
	CallID         string
	ProviderCallID string
	Name           string
	Args           json.RawMessage
	IdempotencyKey string
	Attempt        int
}

// Result is the outcome of executing or reconciling a tool call.
type Result struct {
	Content   json.RawMessage
	IsError   bool
	Retryable bool
}

// Tool executes an agent tool call.
type Tool interface {
	Spec() Spec
	Execute(ctx context.Context, call Call) (Result, error)
}

// Reconciler is implemented by Reconcilable tools to check whether an in-doubt
// call already took effect after a crash.
type Reconciler interface {
	Reconcile(ctx context.Context, call Call) (Result, bool, error)
}

// Registry stores registered tools and fails closed on unknown effect classes.
type Registry struct {
	tools map[string]Tool
}

// NewRegistry returns an empty tool Registry.
func NewRegistry() *Registry {
	return &Registry{tools: make(map[string]Tool)}
}

// Register adds t to the registry.
func (r *Registry) Register(t Tool) error {
	spec := t.Spec()
	if spec.Name == "" {
		return fmt.Errorf("tools: empty tool name")
	}
	if _, exists := r.tools[spec.Name]; exists {
		return fmt.Errorf("tools: duplicate tool %q", spec.Name)
	}
	r.tools[spec.Name] = t
	return nil
}

// Get retrieves a tool by name.
func (r *Registry) Get(name string) (Tool, bool) {
	t, ok := r.tools[name]
	return t, ok
}

// EffectClass returns the normalized effect class for name, defaulting to
// EffectAtMostOnce for missing tools or undeclared/unknown classes.
func (r *Registry) EffectClass(name string) events.EffectClass {
	t, ok := r.tools[name]
	if !ok {
		return events.EffectAtMostOnce
	}
	return events.NormalizeEffectClass(t.Spec().EffectClass)
}

// Specs returns all registered tool specs sorted by name for deterministic hashing.
func (r *Registry) Specs() []Spec {
	names := make([]string, 0, len(r.tools))
	for name := range r.tools {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]Spec, 0, len(names))
	for _, name := range names {
		s := r.tools[name].Spec()
		s.EffectClass = events.NormalizeEffectClass(s.EffectClass)
		out = append(out, s)
	}
	return out
}

func errorResult(msg string) Result {
	b, _ := json.Marshal(map[string]string{"error": msg})
	return Result{Content: b, IsError: true}
}
