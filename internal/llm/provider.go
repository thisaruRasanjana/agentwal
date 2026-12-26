package llm

import (
	"context"
	"encoding/json"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

// ToolSpec describes a tool exposed to the model.
type ToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema,omitempty"`
}

// ToolCall represents a tool invocation emitted by the model.
type ToolCall struct {
	ProviderCallID string          `json:"provider_call_id,omitempty"`
	Name           string          `json:"name"`
	Args           json.RawMessage `json:"args"`
}

// Message is a single turn sent to the provider.
type Message struct {
	Role             string     `json:"role"`
	Text             string     `json:"text,omitempty"`
	ToolCalls        []ToolCall `json:"tool_calls,omitempty"`
	ToolCallID       string     `json:"tool_call_id,omitempty"`
	ToolName         string     `json:"tool_name,omitempty"`
	IsError          bool       `json:"is_error,omitempty"`
	OperatorSupplied bool       `json:"operator_supplied,omitempty"`
}

// Request is the canonical input sent to an LLM Provider.
// TemperatureBPS uses fixed-point basis points (e.g. 10000 = 1.0) to avoid floats.
type Request struct {
	Model          string     `json:"model"`
	SystemPrompt   string     `json:"system_prompt,omitempty"`
	Messages       []Message  `json:"messages"`
	Tools          []ToolSpec `json:"tools,omitempty"`
	TemperatureBPS int        `json:"temperature_bps,omitempty"`
	MaxOutputToks  int        `json:"max_output_tokens,omitempty"`
}

// Response is a complete non-streaming response from an LLM Provider.
type Response struct {
	Text         string     `json:"text,omitempty"`
	ToolCalls    []ToolCall `json:"tool_calls,omitempty"`
	StopReason   string     `json:"stop_reason"`
	InputTokens  int64      `json:"input_tokens"`
	OutputTokens int64      `json:"output_tokens"`
	CostMicros   int64      `json:"cost_micros"`
	Attempts     int        `json:"attempts"`
	LatencyMS    int64      `json:"latency_ms"`
}

// ProviderError carries structured failure metadata for LLMFailed events.
type ProviderError struct {
	ErrorClass string
	StatusCode int
	Attempts   int
	LatencyMS  int64
	Retryable  bool
	Message    string
}

func (e *ProviderError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return e.ErrorClass
}

// Provider executes model completions.
type Provider interface {
	Complete(ctx context.Context, req Request) (Response, error)
}

// RequestHash computes SHA-256 over the RFC 8785-style canonical JSON encoding of req.
func RequestHash(req Request) (string, error) {
	return events.CanonicalHash(req)
}
