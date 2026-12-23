# 0001: Clock-free `decide(state)` and per-session deadlines

## Status

Accepted

## Context

`internal/state` must remain pure and deterministic so replay always produces the same decision from the same event log. Checking a wall-clock deadline inside `decide` either leaks `time.Now` into `state` or injects a `now` value that differs during later replays.

## Decision

- Keep `decide(state)` completely clock-free (no `time` import, no injected `now`).
- Keep deterministic budgets (`max_steps`, `max_tokens`, `max_cost`) inside `decide`, derived purely from recorded events.
- Enforce wall-clock `deadline` in the engine via a per-session `context.Context` deadline. Each `resume` appends `RunResumed` and starts a fresh session deadline, so time spent paused in `NeedsAttention` never consumes the budget.
- When the session deadline trips, the engine logs `DeadlineExceeded` and transitions the run to `Paused` (resumable).

## Consequences

- Replay verification stays strictly deterministic across time.
- Runs paused awaiting operator intervention do not immediately expire on resume.
- Callers expecting a total wall-clock cap across multiple resumes must track it externally.
