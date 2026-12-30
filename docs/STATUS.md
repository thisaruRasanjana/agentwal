# AgentWAL Status

*Last updated: 2026-12-30 (branch `m4a-rollup-fix` targeting `main`).*

## Done

- **M0 — Scaffolding (`main`, `1abf721`):** `go.mod` (`github.com/thisaruRasanjana/agentwal`, Go `1.26.1`, stdlib only), `.gitignore`, `.github/workflows/ci.yml` (`go vet`, `staticcheck`, `go test -race`), `docs/ARCHITECTURE.md`, ADRs `0001`–`0005`, package skeleton.
- **M1 — Event log (`main`, PR #1 `1eda583`):** `internal/eventlog` with `[length u32 | crc32c u32 | payload]` framing, Castagnoli CRC32C, segment header with its own CRC32C, 64 MiB default rotation, contiguous `seq` verification, tail-only repair (including deleting incomplete/zeroed trailing segment headers + dir `fsync`), sync modes, fault-injecting `FS`, fatal `fsync`/write poisoning, `MemoryLog`, lock-free `Verify`/`ReadAll`, and fuzz targets (`FuzzReadLog`, `FuzzReadArbitrary`).
- **M2 — Blob store, events, reducer (`main`, PR #2 `42c0e00`):** `internal/blobstore`, `internal/events` (14 event types, per-event `schema_version`, fixed-point `TemperatureBPS`/`CostMicros`, `UseNumber`, RFC 8785-style canonical JSON/hash, fail-closed `NormalizeEffectClass`), and `internal/state` (pure `Apply`/`Fold`, clock-free `Decide`, AST import-ban test, position-ordered parallel tool flushing, golden tests).
- **M3 — Engine happy path (`main`, PR #3 `3e018b7`):** `internal/llm`, `internal/tools` (`calc`, `fs_read`, `fs_write`), `internal/obs` (timeline for all 14 event types), `internal/engine` (`Run`, atomic `meta.json`, > 4 KiB blob offloading, engine-assigned `call_id`/`idempotency_key`, atomic batch intents, deterministic budgets, per-session deadline, `LoadEnvelopes`, `VerifyRun`), and `cmd/agentwal` (`run`, `inspect`, `verify-log`).
- **PRs #4, #5, #6 + cancel-after-success fix (branch `m4a-rollup-fix`, PR targeting `main`):**
  - Rolled up PR #4 (`AgentConfig.Tools` allowlist), PR #5 (`flock`, `IsLocked`, `engine.Resume`), and PR #6 (parent ctx cancel/deadline, risky per-tool timeout stops in `NeedsAttention`, atomic `ErrRunExists`) which had merged into their stacked base branches rather than `main`.
  - Added fix + test (`TestToolSuccessRecordedWhenParentContextCancelledMeanwhile`): if a tool returns success (`err == nil && !IsError`) and the parent context was cancelled meanwhile, `ToolCallFinished` is durably recorded first, then `parentCtx.Err()` is returned.
  - Latest run: `go vet ./...` and `go test -race -count=1 ./...` passed across all packages.
- **Doc alignment & ADR 0006 (`m3-engine-happy`):**
  - Restored Go-specific rules in `AGENTS.md` and added build/run/test commands.
  - Standardized on **M0–M7** from `docs/ARCHITECTURE.md` plus **M8: Rules**.
  - Updated `docs/verification.md` (`run_id` & `format_version` in segment header, `EffectClass` kept, canonical JSON tool-arg matching, `Broken`/`Changed`/`Same` as a later layer on hash diff, resolved open questions).
  - Added `docs/adr/0006-secret-redaction-before-write.md` (implement before M5 real provider or network/shell tools).
  - Documented framing limitation (last-segment middle-record `length` bit flip) and CLI flag order (flags before `<run_id>`).

## Next

1. Review & merge the rollup PR (`m4a-rollup-fix` → `main`) to land PRs #4–#6 and the cancel-after-success fix on `main`.
2. **M4b (plan awaiting approval):** `ledger_append` (`Reconcilable`), `Reconcile` with backoff → `NeedsAttention`, persisted `needs_attention` event visible after restart and in `inspect`, `engine.Resolve` + CLI, retryable `ToolCallFinished` retry loop.
5. **M4c:** `internal/failpoint` hooks + subprocess crash matrix + 5-minute fuzz soak.
6. **Before freezing log v1:** record provider-returned model ID on `LLMResponded` and `tool_version` on `ToolCallIntended`/`RequestedToolCall`.
7. **M5:** implement secret redaction (ADR 0006) before Anthropic adapter, YAML config, `resume`, `ls`, `resolve`.
8. **M6–M8:** replay (verify + exact + changed) & fork & hash diff (+ later `Broken`/`Changed`/`Same` layer), `stats`/benchmarks/demo, tool-call rules & rule-decision events (M8).

## Open questions

- None blocking M3 or M4a. (Rule-decision event schemas are intentionally deferred to M8; `model_version`/provider-returned model ID and `tool_version` are tracked as pre-v1-freeze items.)
- Minor note: `LLMResponded.ResponseRef` currently stores `{"text": ...}` only while tool calls live in `LLMResponded.ToolCalls`.
