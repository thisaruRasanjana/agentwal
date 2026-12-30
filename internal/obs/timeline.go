package obs

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/thisaruRasanjana/agentwal/internal/events"
)

// Entry is a single rendered timeline row derived strictly from the event log.
type Entry struct {
	Seq        uint64      `json:"seq"`
	TS         time.Time   `json:"ts"`
	Type       events.Type `json:"type"`
	Summary    string      `json:"summary"`
	DurationMS int64       `json:"duration_ms,omitempty"`
	CallID     string      `json:"call_id,omitempty"`
	Reconciled bool        `json:"reconciled,omitempty"`
}

// BuildTimeline converts raw event envelopes into inspect timeline entries.
// Every event type in events.CurrentSchemaVersions has an explicit renderer.
func BuildTimeline(envs []events.Envelope) ([]Entry, error) {
	entries := make([]Entry, 0, len(envs))
	intentTS := make(map[string]time.Time)

	for _, env := range envs {
		if err := events.ValidateSchema(env.Type, env.SchemaVersion); err != nil {
			return nil, fmt.Errorf("obs: seq %d: %w", env.Seq, err)
		}
		e := Entry{
			Seq:  env.Seq,
			TS:   env.TS,
			Type: env.Type,
		}

		switch env.Type {
		case events.RunStarted:
			p, err := events.DecodePayload[events.RunStartedPayload](env)
			if err != nil {
				return nil, err
			}
			e.Summary = fmt.Sprintf("model=%s task=%q", p.Config.Model, trunc(p.Task, 60))

		case events.RunResumed:
			p, err := events.DecodePayload[events.RunResumedPayload](env)
			if err != nil {
				return nil, err
			}
			if p.SessionDeadlineMS > 0 {
				e.Summary = fmt.Sprintf("session_deadline=%dms", p.SessionDeadlineMS)
			} else {
				e.Summary = "resumed"
			}

		case events.LLMRequested:
			p, err := events.DecodePayload[events.LLMRequestedPayload](env)
			if err != nil {
				return nil, err
			}
			e.Summary = fmt.Sprintf("step=%d hash=%s", p.Step, shortHash(p.RequestHash))

		case events.LLMResponded:
			p, err := events.DecodePayload[events.LLMRespondedPayload](env)
			if err != nil {
				return nil, err
			}
			e.DurationMS = p.LatencyMS
			e.Summary = fmt.Sprintf("step=%d stop=%s tok=%d/%d tools=%d", p.Step, p.StopReason, p.InputTokens, p.OutputTokens, len(p.ToolCalls))

		case events.LLMFailed:
			p, err := events.DecodePayload[events.LLMFailedPayload](env)
			if err != nil {
				return nil, err
			}
			e.DurationMS = p.LatencyMS
			e.Summary = fmt.Sprintf("step=%d class=%s status=%d attempts=%d retryable=%v", p.Step, p.ErrorClass, p.StatusCode, p.Attempts, p.Retryable)

		case events.ToolCallIntended:
			p, err := events.DecodePayload[events.ToolCallIntendedPayload](env)
			if err != nil {
				return nil, err
			}
			parts := make([]string, 0, len(p.Calls))
			for _, c := range p.Calls {
				intentTS[fmt.Sprintf("%s#%d", c.CallID, c.Attempt)] = env.TS
				parts = append(parts, fmt.Sprintf("%s:%s(a%d,%s)", c.CallID, c.ToolName, c.Attempt, c.EffectClass))
			}
			e.Summary = strings.Join(parts, ", ")

		case events.ToolCallFinished:
			p, err := events.DecodePayload[events.ToolCallFinishedPayload](env)
			if err != nil {
				return nil, err
			}
			e.CallID = p.CallID
			e.Reconciled = p.Reconciled
			if p.DurationMS > 0 {
				e.DurationMS = p.DurationMS
			} else if start, ok := intentTS[fmt.Sprintf("%s#%d", p.CallID, p.Attempt)]; ok && !env.TS.Before(start) {
				e.DurationMS = env.TS.Sub(start).Milliseconds()
			}
			extra := ""
			if p.Reconciled {
				extra = " reconciled=true"
			}
			e.Summary = fmt.Sprintf("call=%s a%d status=%s%s", p.CallID, p.Attempt, p.Status, extra)

		case events.ToolCallResolved:
			p, err := events.DecodePayload[events.ToolCallResolvedPayload](env)
			if err != nil {
				return nil, err
			}
			e.CallID = p.CallID
			e.Summary = fmt.Sprintf("call=%s decision=%s", p.CallID, p.Decision)

		case events.RunNeedsAttention:
			p, err := events.DecodePayload[events.RunNeedsAttentionPayload](env)
			if err != nil {
				return nil, err
			}
			e.Summary = fmt.Sprintf("calls=[%s] reason=%q", strings.Join(p.CallIDs, ","), trunc(p.Reason, 60))

		case events.ForkPoint:
			p, err := events.DecodePayload[events.ForkPointPayload](env)
			if err != nil {
				return nil, err
			}
			e.Summary = fmt.Sprintf("parent=%s at=%d override_model=%s", p.ParentRunID, p.ForkSeq, p.OverrideConfig.Model)

		case events.BudgetExceeded:
			p, err := events.DecodePayload[events.BudgetExceededPayload](env)
			if err != nil {
				return nil, err
			}
			e.Summary = fmt.Sprintf("%s limit=%d actual=%d", p.Kind, p.Limit, p.Actual)

		case events.DeadlineExceeded:
			p, err := events.DecodePayload[events.DeadlineExceededPayload](env)
			if err != nil {
				return nil, err
			}
			e.Summary = fmt.Sprintf("deadline=%dms", p.DeadlineMS)

		case events.RunCompleted:
			p, err := events.DecodePayload[events.RunCompletedPayload](env)
			if err != nil {
				return nil, err
			}
			e.Summary = fmt.Sprintf("final=%q", trunc(p.FinalText, 60))

		case events.RunFailed:
			p, err := events.DecodePayload[events.RunFailedPayload](env)
			if err != nil {
				return nil, err
			}
			e.Summary = fmt.Sprintf("reason=%q", trunc(p.Reason, 60))

		case events.RunCancelled:
			p, err := events.DecodePayload[events.RunCancelledPayload](env)
			if err != nil {
				return nil, err
			}
			e.Summary = fmt.Sprintf("reason=%q", trunc(p.Reason, 60))

		default:
			return nil, fmt.Errorf("obs: no renderer for event type %q", env.Type)
		}

		entries = append(entries, e)
	}

	return entries, nil
}

// FormatTimeline renders entries as a readable plain-text timeline.
func FormatTimeline(entries []Entry) string {
	var b strings.Builder
	for _, e := range entries {
		dur := "-"
		if e.DurationMS > 0 {
			dur = fmt.Sprintf("%dms", e.DurationMS)
		}
		fmt.Fprintf(&b, "%4d  %s  %-19s  %8s  %s\n",
			e.Seq,
			e.TS.UTC().Format("15:04:05"),
			e.Type,
			dur,
			e.Summary,
		)
	}
	return b.String()
}

// FormatTimelineJSON renders entries as indented JSON for inspect --json.
func FormatTimelineJSON(entries []Entry) ([]byte, error) {
	return json.MarshalIndent(entries, "", "  ")
}

func trunc(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}

func shortHash(h string) string {
	if len(h) <= 12 {
		return h
	}
	return h[:12]
}
