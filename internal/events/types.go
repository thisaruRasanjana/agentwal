package events

import (
	"encoding/json"
	"time"
)

// Type identifies an event type in the WAL.
type Type string

// Event types from docs/ARCHITECTURE.md section 4.
const (
	RunStarted       Type = "run_started"
	RunResumed       Type = "run_resumed"
	LLMRequested     Type = "llm_requested"
	LLMResponded     Type = "llm_responded"
	LLMFailed        Type = "llm_failed"
	ToolCallIntended Type = "tool_call_intended"
	ToolCallFinished Type = "tool_call_finished"
	ToolCallResolved  Type = "tool_call_resolved"
	RunNeedsAttention Type = "run_needs_attention"
	ForkPoint         Type = "fork_point"
	BudgetExceeded   Type = "budget_exceeded"
	DeadlineExceeded Type = "deadline_exceeded"
	RunCompleted     Type = "run_completed"
	RunFailed        Type = "run_failed"
	RunCancelled     Type = "run_cancelled"
)

// CurrentSchemaVersions defines the supported schema version per event type,
// independent of the eventlog segment format version.
var CurrentSchemaVersions = map[Type]int{
	RunStarted:       1,
	RunResumed:       1,
	LLMRequested:     1,
	LLMResponded:     1,
	LLMFailed:        1,
	ToolCallIntended: 1,
	ToolCallFinished: 1,
	ToolCallResolved:  1,
	RunNeedsAttention: 1,
	ForkPoint:         1,
	BudgetExceeded:   1,
	DeadlineExceeded: 1,
	RunCompleted:     1,
	RunFailed:        1,
	RunCancelled:     1,
}

// Envelope wraps every serialized event stored in the event log.
// TS is wall-clock time for humans only and is never read by the reducer.
type Envelope struct {
	Seq           uint64          `json:"seq"`
	Type          Type            `json:"type"`
	SchemaVersion int             `json:"schema_version"`
	TS            time.Time       `json:"ts"`
	Payload       json.RawMessage `json:"payload"`
}

// ContentRef points to either inline JSON or a SHA-256 blobstore reference.
type ContentRef struct {
	Inline  json.RawMessage `json:"inline,omitempty"`
	BlobRef string          `json:"blob_ref,omitempty"`
}

// InlineRef builds an inline ContentRef from raw JSON bytes or string.
func InlineRef(raw string) ContentRef {
	return ContentRef{Inline: json.RawMessage(raw)}
}

// EffectClass declares how a tool behaves under crash recovery.
type EffectClass string

const (
	EffectPure         EffectClass = "pure"
	EffectIdempotent   EffectClass = "idempotent"
	EffectReconcilable EffectClass = "reconcilable"
	EffectAtMostOnce   EffectClass = "at_most_once"
)

// NormalizeEffectClass returns EffectAtMostOnce for empty or unknown classes
// so recovery always fails closed.
func NormalizeEffectClass(c EffectClass) EffectClass {
	switch c {
	case EffectPure, EffectIdempotent, EffectReconcilable, EffectAtMostOnce:
		return c
	default:
		return EffectAtMostOnce
	}
}

// Tool execution outcome statuses.
const (
	ToolStatusOK    = "ok"
	ToolStatusError = "error"
)

// Operator decisions for ToolCallResolved.
const (
	ResolveSucceeded = "succeeded"
	ResolveFailed    = "failed"
	ResolveRetry     = "retry"
)

// AgentConfig stores the deterministic agent configuration.
// TemperatureBPS uses fixed-point basis points (e.g. 10000 = 1.0) to avoid
// floats in hashed request/config structures.
type AgentConfig struct {
	Model          string   `json:"model"`
	SystemPrompt   string   `json:"system_prompt,omitempty"`
	Tools          []string `json:"tools,omitempty"`
	TemperatureBPS int      `json:"temperature_bps,omitempty"`
	MaxOutputToks  int      `json:"max_output_tokens,omitempty"`
}

// Limits holds deterministic run budgets (checked inside decide).
// Cost uses micro-dollars ($1.00 = 1_000_000) to avoid float rounding issues.
type Limits struct {
	MaxSteps      int   `json:"max_steps,omitempty"`
	MaxTokens     int64 `json:"max_tokens,omitempty"`
	MaxCostMicros int64 `json:"max_cost_micros,omitempty"`
}

// RunStartedPayload is the payload for RunStarted.
type RunStartedPayload struct {
	Task        string      `json:"task"`
	Config      AgentConfig `json:"config"`
	ConfigHash  string      `json:"config_hash"`
	Limits      Limits      `json:"limits"`
	ParentRunID string      `json:"parent_run_id,omitempty"`
	ForkSeq     uint64      `json:"fork_seq,omitempty"`
}

// RunResumedPayload is the payload for RunResumed.
type RunResumedPayload struct {
	SessionDeadlineMS int64 `json:"session_deadline_ms,omitempty"`
}

// LLMRequestedPayload is the payload for LLMRequested.
type LLMRequestedPayload struct {
	Step        int        `json:"step"`
	RequestHash string     `json:"request_hash"`
	RequestRef  ContentRef `json:"request_ref"`
}

// RequestedToolCall records a tool invocation requested by the LLM.
type RequestedToolCall struct {
	CallID         string     `json:"call_id"`
	ProviderCallID string     `json:"provider_call_id,omitempty"`
	Position       int        `json:"position"`
	ToolName       string     `json:"tool_name"`
	ArgsRef        ContentRef `json:"args_ref"`
}

// LLMRespondedPayload is the payload for LLMResponded.
type LLMRespondedPayload struct {
	Step         int                 `json:"step"`
	ResponseRef  ContentRef          `json:"response_ref"`
	StopReason   string              `json:"stop_reason"`
	InputTokens  int64               `json:"input_tokens"`
	OutputTokens int64               `json:"output_tokens"`
	CostMicros   int64               `json:"cost_micros"`
	LatencyMS    int64               `json:"latency_ms"`
	Attempts     int                 `json:"attempts"`
	ToolCalls    []RequestedToolCall `json:"tool_calls,omitempty"`
}

// LLMFailedPayload is the payload for LLMFailed.
type LLMFailedPayload struct {
	Step       int    `json:"step"`
	ErrorClass string `json:"error_class"`
	StatusCode int    `json:"status_code,omitempty"`
	Attempts   int    `json:"attempts"`
	LatencyMS  int64  `json:"latency_ms"`
	Retryable  bool   `json:"retryable"`
	Message    string `json:"message,omitempty"`
}

// ToolCallIntent describes a single tool call intent inside a ToolCallIntended record.
type ToolCallIntent struct {
	CallID         string      `json:"call_id"`
	ProviderCallID string      `json:"provider_call_id,omitempty"`
	Step           int         `json:"step"`
	Position       int         `json:"position"`
	ToolName       string      `json:"tool_name"`
	ArgsRef        ContentRef  `json:"args_ref"`
	EffectClass    EffectClass `json:"effect_class"`
	IdempotencyKey string      `json:"idempotency_key"`
	Attempt        int         `json:"attempt"`
}

// ToolCallIntendedPayload holds all intents for a step (atomic batch record)
// or a single-call record on retry.
type ToolCallIntendedPayload struct {
	Calls []ToolCallIntent `json:"calls"`
}

// ToolCallFinishedPayload is the payload for ToolCallFinished.
type ToolCallFinishedPayload struct {
	CallID     string     `json:"call_id"`
	Attempt    int        `json:"attempt"`
	Status     string     `json:"status"`
	Retryable  bool       `json:"retryable,omitempty"`
	Reconciled bool       `json:"reconciled,omitempty"`
	ResultRef  ContentRef `json:"result_ref"`
	DurationMS int64      `json:"duration_ms"`
}

// ToolCallResolvedPayload is the payload for ToolCallResolved.
type ToolCallResolvedPayload struct {
	CallID       string `json:"call_id"`
	Decision     string `json:"decision"`
	ResultText   string `json:"result_text,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
	Note         string `json:"note,omitempty"`
}

// RunNeedsAttentionPayload persists unresolved in-doubt tool calls so
// needs_attention survives restarts and appears in inspect.
type RunNeedsAttentionPayload struct {
	CallIDs []string `json:"call_ids"`
	Reason  string   `json:"reason"`
}

// ForkPointPayload is the payload for ForkPoint.
type ForkPointPayload struct {
	ParentRunID        string      `json:"parent_run_id"`
	ForkSeq            uint64      `json:"fork_seq"`
	OverrideConfig     AgentConfig `json:"override_config"`
	OverrideConfigHash string      `json:"override_config_hash"`
}

// BudgetExceededPayload is the payload for BudgetExceeded.
type BudgetExceededPayload struct {
	Kind   string `json:"kind"`
	Limit  int64  `json:"limit"`
	Actual int64  `json:"actual"`
}

// DeadlineExceededPayload is the payload for DeadlineExceeded.
type DeadlineExceededPayload struct {
	DeadlineMS int64 `json:"deadline_ms"`
}

// RunCompletedPayload is the payload for RunCompleted.
type RunCompletedPayload struct {
	FinalText string `json:"final_text,omitempty"`
}

// RunFailedPayload is the payload for RunFailed.
type RunFailedPayload struct {
	Reason string `json:"reason"`
}

// RunCancelledPayload is the payload for RunCancelled.
type RunCancelledPayload struct {
	Reason string `json:"reason,omitempty"`
}
