# AGENTS.md

Project: **agentwal**, a crash-safe durable execution engine for AI agents in Go.

Read [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) before changing anything. The invariants in section 12 are law.

## Rules

- Write the failing test first, then the implementation.
- Standard library first. Ask before adding a dependency.
- `internal/state` must not import `time`, `math/rand`, `os`, `net`, or anything doing IO. Keep `decide(state)` clock-free.
- Never swallow errors from `write`, `fsync`, or `close`. `fsync` failure is fatal for the run; never retry `fsync`.
- Never delete or rename the `LOCK` file.
- Verify blob SHA-256 on every read and during `verify-log`.
- `schema_version` is per event type and independent of the segment format version.
- A new event type needs: schema entry, reducer case, golden test, and `inspect` rendering.
- Run `go vet ./...`, `staticcheck ./...`, and `go test -race ./...` before declaring done.
- Keep diffs small. One milestone per branch; do not refactor unrelated code.
- If a requirement is ambiguous, stop and ask instead of guessing.
