package state

import (
	"errors"
	"fmt"
	"sort"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

// Status represents the lifecycle state of a run.
type Status string

const (
	StatusCreated        Status = "created"
	StatusRunning        Status = "running"
	StatusCompleted      Status = "completed"
	StatusFailed         Status = "failed"
	StatusCancelled      Status = "cancelled"
	StatusPaused         Status = "paused"
	StatusNeedsAttention Status = "needs_attention"
)

// CallStatus represents the lifecycle state of a logical tool call.
type CallStatus string

const (
	CallPendingIntent CallStatus = "pending_intent"
	CallIntended      CallStatus = "intended"
	CallFinished      CallStatus = "finished"
	CallInDoubt       CallStatus = "in_doubt"
	CallResolved      CallStatus = "resolved"
)

// ErrInDoubtCall is returned when an operation (such as ForkPoint) is forbidden
// while one or more tool calls are unresolved/in doubt.
var ErrInDoubtCall = errors.New("state: unresolved in-doubt tool call")

// Usage accumulates token and recorded cost totals.
type Usage struct {
	InputTokens  int64
	OutputTokens int64
	TotalTokens  int64
	CostMicros   int64
}

// PendingLLMRequest tracks an in-flight LLMRequested event awaiting response or failure.
type PendingLLMRequest struct {
	Step        int
	RequestHash string
	RequestRef  events.ContentRef
}

// Message is a conversation entry derived strictly from the event log.
// Tool result messages are appended in model-emitted Position order, never completion order.
type Message struct {
	Role             string
	Text             string
	ContentRef       events.ContentRef
	CallID           string
	ProviderCallID   string
	ToolName         string
	ToolCalls        []events.RequestedToolCall
	IsError          bool
	OperatorSupplied bool
}

// CallState tracks a single logical tool call across attempts.
type CallState struct {
	CallID         string
	ProviderCallID string
	Step           int
	Position       int
	ToolName       string
	ArgsRef        events.ContentRef
	EffectClass    events.EffectClass
	IdempotencyKey string
	Attempt        int
	NextAttempt    int
	Status         CallStatus
	ResultStatus   string
	Retryable      bool
	Reconciled     bool
	ResultRef      events.ContentRef
	OperatorResult string
	OperatorError  string
	OperatorNote   string
}

// RunState is the pure, deterministic projection of a run's event log.
type RunState struct {
	Status               Status
	Task                 string
	Config               events.AgentConfig
	ConfigHash           string
	Limits               events.Limits
	Step                 int
	Usage                Usage
	Messages             []Message
	PendingLLM           *PendingLLMRequest
	PendingStepCalls     []string // engine call IDs for current step in emission Position order
	Calls                map[string]*CallState
	LastSeq              uint64
	ParentRunID          string
	ForkSeq              uint64
	FailureReason        string
	BudgetExceededReason string
	LastLLMError         *events.LLMFailedPayload
	StepToolsFlushed     bool
}

// New returns an empty initial RunState.
func New() RunState {
	return RunState{
		Status: StatusCreated,
		Calls:  make(map[string]*CallState),
	}
}

// Clone returns a deep copy of RunState so Apply stays pure.
func (s RunState) Clone() RunState {
	out := s
	if s.Messages != nil {
		out.Messages = make([]Message, len(s.Messages))
		for i, m := range s.Messages {
			mc := m
			if m.ToolCalls != nil {
				mc.ToolCalls = append([]events.RequestedToolCall(nil), m.ToolCalls...)
			}
			out.Messages[i] = mc
		}
	}
	if s.PendingLLM != nil {
		cp := *s.PendingLLM
		out.PendingLLM = &cp
	}
	if s.PendingStepCalls != nil {
		out.PendingStepCalls = append([]string(nil), s.PendingStepCalls...)
	}
	out.Calls = make(map[string]*CallState, len(s.Calls))
	for k, v := range s.Calls {
		cp := *v
		out.Calls[k] = &cp
	}
	if s.LastLLMError != nil {
		cp := *s.LastLLMError
		out.LastLLMError = &cp
	}
	return out
}

// Fold reduces a sequence of envelopes into the resulting RunState.
func Fold(envs []events.Envelope) (RunState, error) {
	s := New()
	for _, env := range envs {
		var err error
		s, err = Apply(s, env)
		if err != nil {
			return s, fmt.Errorf("state: fold seq %d (%s): %w", env.Seq, env.Type, err)
		}
	}
	return s, nil
}

// Apply applies a single event envelope to RunState and returns the next state.
// It is pure and total over known event types; unknown types or unsupported
// per-event schema versions return an error.
func Apply(prev RunState, env events.Envelope) (RunState, error) {
	if err := events.ValidateSchema(env.Type, env.SchemaVersion); err != nil {
		return prev, err
	}

	s := prev.Clone()
	s.LastSeq = env.Seq

	switch env.Type {
	case events.RunStarted:
		p, err := events.DecodePayload[events.RunStartedPayload](env)
		if err != nil {
			return prev, err
		}
		s.Status = StatusRunning
		s.Task = p.Task
		s.Config = p.Config
		s.ConfigHash = p.ConfigHash
		s.Limits = p.Limits
		s.ParentRunID = p.ParentRunID
		s.ForkSeq = p.ForkSeq
		s.Messages = append(s.Messages, Message{Role: "user", Text: p.Task})
		return s, nil

	case events.RunResumed:
		if _, err := events.DecodePayload[events.RunResumedPayload](env); err != nil {
			return prev, err
		}
		if s.Status == StatusPaused || s.Status == StatusCreated || s.Status == StatusRunning {
			s.Status = StatusRunning
		}
		s.LastLLMError = nil
		return s, nil

	case events.LLMRequested:
		p, err := events.DecodePayload[events.LLMRequestedPayload](env)
		if err != nil {
			return prev, err
		}
		s.PendingLLM = &PendingLLMRequest{
			Step:        p.Step,
			RequestHash: p.RequestHash,
			RequestRef:  p.RequestRef,
		}
		s.LastLLMError = nil
		return s, nil

	case events.LLMResponded:
		p, err := events.DecodePayload[events.LLMRespondedPayload](env)
		if err != nil {
			return prev, err
		}
		s.PendingLLM = nil
		s.LastLLMError = nil
		if p.Step > s.Step {
			s.Step = p.Step
		}
		s.Usage.InputTokens += p.InputTokens
		s.Usage.OutputTokens += p.OutputTokens
		s.Usage.TotalTokens += p.InputTokens + p.OutputTokens
		s.Usage.CostMicros += p.CostMicros

		toolCalls := append([]events.RequestedToolCall(nil), p.ToolCalls...)
		sort.Slice(toolCalls, func(i, j int) bool {
			return toolCalls[i].Position < toolCalls[j].Position
		})
		s.Messages = append(s.Messages, Message{
			Role:       "assistant",
			ContentRef: p.ResponseRef,
			ToolCalls:  toolCalls,
		})

		s.PendingStepCalls = nil
		s.StepToolsFlushed = false
		if len(toolCalls) > 0 {
			for _, tc := range toolCalls {
				s.PendingStepCalls = append(s.PendingStepCalls, tc.CallID)
				s.Calls[tc.CallID] = &CallState{
					CallID:         tc.CallID,
					ProviderCallID: tc.ProviderCallID,
					Step:           p.Step,
					Position:       tc.Position,
					ToolName:       tc.ToolName,
					ArgsRef:        tc.ArgsRef,
					NextAttempt:    1,
					Status:         CallPendingIntent,
				}
			}
		}
		return s, nil

	case events.LLMFailed:
		p, err := events.DecodePayload[events.LLMFailedPayload](env)
		if err != nil {
			return prev, err
		}
		s.PendingLLM = nil
		cp := p
		s.LastLLMError = &cp
		if p.Retryable {
			s.Status = StatusPaused
		}
		return s, nil

	case events.ToolCallIntended:
		p, err := events.DecodePayload[events.ToolCallIntendedPayload](env)
		if err != nil {
			return prev, err
		}
		for _, intent := range p.Calls {
			cs, ok := s.Calls[intent.CallID]
			if !ok {
				cs = &CallState{
					CallID:         intent.CallID,
					ProviderCallID: intent.ProviderCallID,
					Step:           intent.Step,
					Position:       intent.Position,
					ToolName:       intent.ToolName,
				}
				s.Calls[intent.CallID] = cs
			}
			cs.ProviderCallID = intent.ProviderCallID
			cs.ArgsRef = intent.ArgsRef
			cs.EffectClass = events.NormalizeEffectClass(intent.EffectClass)
			if cs.IdempotencyKey == "" {
				cs.IdempotencyKey = intent.IdempotencyKey
			}
			cs.Attempt = intent.Attempt
			cs.NextAttempt = intent.Attempt
			cs.Status = CallIntended
		}
		if s.Status == StatusNeedsAttention && !s.hasInDoubtOrUnfinished() {
			s.Status = StatusRunning
		}
		return s, nil

	case events.ToolCallFinished:
		p, err := events.DecodePayload[events.ToolCallFinishedPayload](env)
		if err != nil {
			return prev, err
		}
		cs, ok := s.Calls[p.CallID]
		if !ok {
			return prev, fmt.Errorf("unknown tool call %q", p.CallID)
		}
		cs.Attempt = p.Attempt
		cs.NextAttempt = p.Attempt
		if p.Retryable {
			cs.NextAttempt = p.Attempt + 1
		}
		cs.ResultStatus = p.Status
		cs.Retryable = p.Retryable
		cs.Reconciled = p.Reconciled
		cs.ResultRef = p.ResultRef
		cs.Status = CallFinished
		if s.Status == StatusNeedsAttention && !s.hasInDoubtOrUnfinished() {
			s.Status = StatusRunning
		}
		s.maybeFlushStepToolMessages()
		return s, nil

	case events.ToolCallResolved:
		p, err := events.DecodePayload[events.ToolCallResolvedPayload](env)
		if err != nil {
			return prev, err
		}
		cs, ok := s.Calls[p.CallID]
		if !ok {
			return prev, fmt.Errorf("unknown tool call %q", p.CallID)
		}
		cs.OperatorNote = p.Note
		switch p.Decision {
		case events.ResolveSucceeded:
			cs.Status = CallResolved
			cs.ResultStatus = events.ToolStatusOK
			cs.OperatorResult = p.ResultText
			cs.Retryable = false
			if s.Status == StatusNeedsAttention && !s.hasInDoubtOrUnfinished() {
				s.Status = StatusRunning
			}
			s.maybeFlushStepToolMessages()
		case events.ResolveFailed:
			cs.Status = CallResolved
			cs.ResultStatus = events.ToolStatusError
			cs.OperatorError = p.ErrorMessage
			cs.Retryable = false
			if s.Status == StatusNeedsAttention && !s.hasInDoubtOrUnfinished() {
				s.Status = StatusRunning
			}
			s.maybeFlushStepToolMessages()
		case events.ResolveRetry:
			cs.Status = CallPendingIntent
			cs.NextAttempt = cs.Attempt + 1
			cs.Retryable = false
			if s.Status == StatusNeedsAttention && !s.hasInDoubtOrUnfinished() {
				s.Status = StatusRunning
			}
		default:
			return prev, fmt.Errorf("unknown resolve decision %q", p.Decision)
		}
		return s, nil

	case events.RunNeedsAttention:
		p, err := events.DecodePayload[events.RunNeedsAttentionPayload](env)
		if err != nil {
			return prev, err
		}
		for _, id := range p.CallIDs {
			cs, ok := s.Calls[id]
			if !ok {
				return prev, fmt.Errorf("unknown tool call %q", id)
			}
			cs.Status = CallInDoubt
		}
		s.Status = StatusNeedsAttention
		return s, nil

	case events.ForkPoint:
		p, err := events.DecodePayload[events.ForkPointPayload](env)
		if err != nil {
			return prev, err
		}
		if s.HasUnresolvedCalls() {
			return prev, ErrInDoubtCall
		}
		s.ParentRunID = p.ParentRunID
		s.ForkSeq = p.ForkSeq
		s.Config = p.OverrideConfig
		s.ConfigHash = p.OverrideConfigHash
		if s.Status == StatusPaused {
			s.Status = StatusRunning
		}
		return s, nil

	case events.BudgetExceeded:
		p, err := events.DecodePayload[events.BudgetExceededPayload](env)
		if err != nil {
			return prev, err
		}
		s.BudgetExceededReason = fmt.Sprintf("%s limit %d reached (actual %d)", p.Kind, p.Limit, p.Actual)
		return s, nil

	case events.DeadlineExceeded:
		if _, err := events.DecodePayload[events.DeadlineExceededPayload](env); err != nil {
			return prev, err
		}
		s.Status = StatusPaused
		return s, nil

	case events.RunCompleted:
		if _, err := events.DecodePayload[events.RunCompletedPayload](env); err != nil {
			return prev, err
		}
		s.Status = StatusCompleted
		s.PendingLLM = nil
		return s, nil

	case events.RunFailed:
		p, err := events.DecodePayload[events.RunFailedPayload](env)
		if err != nil {
			return prev, err
		}
		s.Status = StatusFailed
		s.FailureReason = p.Reason
		s.PendingLLM = nil
		return s, nil

	case events.RunCancelled:
		p, err := events.DecodePayload[events.RunCancelledPayload](env)
		if err != nil {
			return prev, err
		}
		s.Status = StatusCancelled
		s.FailureReason = p.Reason
		s.PendingLLM = nil
		return s, nil
	}

	return prev, fmt.Errorf("%w: %q", events.ErrUnknownEventType, env.Type)
}

// HasUnresolvedCalls reports whether any tool call is currently intended,
// pending intent, or marked in doubt.
func (s RunState) HasUnresolvedCalls() bool {
	for _, cs := range s.Calls {
		if cs.Status == CallIntended || cs.Status == CallInDoubt || cs.Status == CallPendingIntent {
			return true
		}
	}
	return false
}

func (s RunState) hasInDoubtOrUnfinished() bool {
	for _, cs := range s.Calls {
		if cs.Status == CallInDoubt {
			return true
		}
	}
	return false
}

// MarkInDoubt returns a copy of prev with the specified call IDs marked
// CallInDoubt and Status set to StatusNeedsAttention.
func MarkInDoubt(prev RunState, callIDs []string) RunState {
	if len(callIDs) == 0 {
		return prev
	}
	s := prev.Clone()
	for _, id := range callIDs {
		if cs, ok := s.Calls[id]; ok {
			cs.Status = CallInDoubt
		}
	}
	s.Status = StatusNeedsAttention
	return s
}

// maybeFlushStepToolMessages appends tool result messages for the current step
// ONLY once all calls in PendingStepCalls are terminal, ordered strictly by Position.
func (s *RunState) maybeFlushStepToolMessages() {
	if s.StepToolsFlushed || len(s.PendingStepCalls) == 0 {
		return
	}
	stepCalls := make([]*CallState, 0, len(s.PendingStepCalls))
	for _, id := range s.PendingStepCalls {
		cs, ok := s.Calls[id]
		if !ok {
			return
		}
		if cs.Status != CallFinished && cs.Status != CallResolved {
			return
		}
		if cs.Status == CallFinished && cs.Retryable {
			return
		}
		stepCalls = append(stepCalls, cs)
	}
	sort.Slice(stepCalls, func(i, j int) bool {
		return stepCalls[i].Position < stepCalls[j].Position
	})
	for _, cs := range stepCalls {
		msg := Message{
			Role:           "tool",
			CallID:         cs.CallID,
			ProviderCallID: cs.ProviderCallID,
			ToolName:       cs.ToolName,
			ContentRef:     cs.ResultRef,
			IsError:        cs.ResultStatus == events.ToolStatusError,
		}
		if cs.Status == CallResolved {
			msg.OperatorSupplied = true
			if cs.ResultStatus == events.ToolStatusOK {
				msg.Text = cs.OperatorResult
			} else {
				msg.Text = cs.OperatorError
			}
		}
		s.Messages = append(s.Messages, msg)
	}
	s.StepToolsFlushed = true
}

// ActionKind identifies the next action decided from RunState.
type ActionKind string

const (
	ActionCallLLM        ActionKind = "call_llm"
	ActionRunTools       ActionKind = "run_tools"
	ActionExecuteTools   ActionKind = "execute_tools"
	ActionFinish         ActionKind = "finish"
	ActionFail           ActionKind = "fail"
	ActionBudgetExceeded ActionKind = "budget_exceeded"
	ActionWait           ActionKind = "wait"
)

// PlannedToolCall describes a call that needs an intent record written (or executed).
type PlannedToolCall struct {
	CallID         string
	ProviderCallID string
	Step           int
	Position       int
	ToolName       string
	ArgsRef        events.ContentRef
	EffectClass    events.EffectClass
	IdempotencyKey string
	Attempt        int
}

// Action is the pure output of Decide(state).
type Action struct {
	Kind         ActionKind
	ToolCalls    []PlannedToolCall
	BudgetKind   string
	BudgetLimit  int64
	BudgetActual int64
	Reason       string
}

// Decide determines the next action from RunState purely and deterministically.
// It takes no clock input and never depends on map iteration order.
func Decide(s RunState) Action {
	switch s.Status {
	case StatusCompleted, StatusFailed, StatusCancelled, StatusPaused, StatusNeedsAttention:
		return Action{Kind: ActionWait}
	}

	if s.PendingLLM != nil {
		return Action{Kind: ActionCallLLM}
	}

	if s.hasInDoubtOrUnfinished() {
		return Action{Kind: ActionWait}
	}

	// Deterministic sorted traversal of pending calls for the current step.
	if len(s.PendingStepCalls) > 0 && !s.StepToolsFlushed {
		var needIntent []PlannedToolCall
		var needExec []PlannedToolCall
		for _, id := range s.PendingStepCalls {
			cs := s.Calls[id]
			if cs == nil {
				continue
			}
			planned := PlannedToolCall{
				CallID:         cs.CallID,
				ProviderCallID: cs.ProviderCallID,
				Step:           cs.Step,
				Position:       cs.Position,
				ToolName:       cs.ToolName,
				ArgsRef:        cs.ArgsRef,
				EffectClass:    cs.EffectClass,
				IdempotencyKey: cs.IdempotencyKey,
				Attempt:        cs.NextAttempt,
			}
			switch cs.Status {
			case CallPendingIntent:
				needIntent = append(needIntent, planned)
			case CallIntended:
				needExec = append(needExec, planned)
			case CallFinished:
				// Auto-retry retryable errors ONLY for Pure and Idempotent.
				// Reconcilable must Reconcile first; AtMostOnce goes to needs_attention.
				if cs.Retryable && (cs.EffectClass == events.EffectPure || cs.EffectClass == events.EffectIdempotent) {
					needIntent = append(needIntent, planned)
				}
			}
		}
		sort.Slice(needIntent, func(i, j int) bool { return needIntent[i].Position < needIntent[j].Position })
		sort.Slice(needExec, func(i, j int) bool { return needExec[i].Position < needExec[j].Position })
		if len(needIntent) > 0 {
			return Action{Kind: ActionRunTools, ToolCalls: needIntent}
		}
		if len(needExec) > 0 {
			return Action{Kind: ActionExecuteTools, ToolCalls: needExec}
		}
		// Pending step calls are still unresolved (e.g. awaiting Reconcile or operator review).
		return Action{Kind: ActionWait}
	}

	if s.LastLLMError != nil && !s.LastLLMError.Retryable {
		return Action{Kind: ActionFail, Reason: s.LastLLMError.Message}
	}

	if s.BudgetExceededReason != "" {
		return Action{Kind: ActionFail, Reason: s.BudgetExceededReason}
	}

	if s.Limits.MaxSteps > 0 && s.Step >= s.Limits.MaxSteps {
		return Action{
			Kind:         ActionBudgetExceeded,
			BudgetKind:   "max_steps",
			BudgetLimit:  int64(s.Limits.MaxSteps),
			BudgetActual: int64(s.Step),
		}
	}
	if s.Limits.MaxTokens > 0 && s.Usage.TotalTokens >= s.Limits.MaxTokens {
		return Action{
			Kind:         ActionBudgetExceeded,
			BudgetKind:   "max_tokens",
			BudgetLimit:  s.Limits.MaxTokens,
			BudgetActual: s.Usage.TotalTokens,
		}
	}
	if s.Limits.MaxCostMicros > 0 && s.Usage.CostMicros >= s.Limits.MaxCostMicros {
		return Action{
			Kind:         ActionBudgetExceeded,
			BudgetKind:   "max_cost",
			BudgetLimit:  s.Limits.MaxCostMicros,
			BudgetActual: s.Usage.CostMicros,
		}
	}

	if len(s.Messages) > 0 {
		last := s.Messages[len(s.Messages)-1]
		if last.Role == "assistant" && len(last.ToolCalls) == 0 {
			return Action{Kind: ActionFinish}
		}
	}

	return Action{Kind: ActionCallLLM}
}
