# AgentWAL: instructions for coding agents

## What this project is
A durable execution engine for AI agent runs: a checkpointed event log, crash
resume, replay and diff. It is a portfolio project for ML systems and
infrastructure engineering, so correctness and clear design matter more than
feature count.

## Read first, every session
1. [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md): full specification (the invariants in section 12 are law).
2. [docs/verification.md](docs/verification.md): replay, comparison and rules.
3. [docs/STATUS.md](docs/STATUS.md): what is done and what is next.

If these documents disagree with each other or with the code, say so and ask.
Do not silently pick one.

## Milestones, in order (M0–M8)
Follow M0–M7 from [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) section 14, plus:
- **M8 — Rules:** live and post-run tool-call rules (allow, block, require approval) and rule-decision events.

Do not start a milestone until the tests for the one before it pass.

## Invariants
- The event log is append-only. Never rewrite a recorded event.
- Persist the intent to call a tool before calling it, and the result after.
- A call with intent but no result has an unknown outcome. Follow section 6 and ADR 0003: re-run `Pure`/`Idempotent`, call `Reconcile` on `Reconcilable` (never falling through to `Execute` on error), and stop in `NeedsAttention` on `AtMostOnce` (default).
- Replay never performs a real side effect.
- The log format is versioned (`schema_version` per event type, independent of the segment format version).

## Go and engineering rules
- Write the failing test first, then the implementation.
- Standard library first. Ask before adding a dependency.
- `internal/state` must not import `time`, `math/rand`, `os`, `net`, or anything doing IO. Keep `decide(state)` clock-free.
- Never swallow errors from `write`, `fsync`, or `close`. `fsync` failure is fatal for the run; never retry `fsync`.
- Never delete or rename the `LOCK` file.
- Verify blob SHA-256 on every read and during `verify-log`.
- A new event type needs: schema entry, reducer case, golden test, and `inspect` rendering.
- Run `go vet ./...`, `staticcheck ./...`, and `go test -race ./...` before declaring done.
- Keep diffs small. One milestone per branch; do not refactor unrelated code.
- If a requirement is ambiguous, stop and ask instead of guessing.

## How to work
- Before coding, state the requirement, your plan and the files you will touch,
  then wait for approval.
- Make small changes, each with tests. Include failure tests for recovery code.
- Run the tests before saying something works, and report what you ran.
- Ask before adding a dependency, changing the log format or changing the
  architecture.
- After each task, update `docs/STATUS.md`: done, next, open questions.

## Build, run and test commands
```sh
# Build the CLI
go build -o bin/agentwal ./cmd/agentwal

# Run (currently uses scripted provider; --data defaults to ./data)
go run ./cmd/agentwal run --task "hello"
go run ./cmd/agentwal inspect --json <run_id>   # flags go before <run_id>
go run ./cmd/agentwal verify-log <run_id>

# Test and vet
go vet ./...
go test -race -count=1 ./...
staticcheck ./...                               # also runs in CI

# WAL fuzzing
go test -fuzz=FuzzReadLog -fuzztime=5m ./internal/eventlog
go test -fuzz=FuzzReadArbitrary -fuzztime=1m ./internal/eventlog
```
