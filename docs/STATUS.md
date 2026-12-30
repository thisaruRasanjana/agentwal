# AgentWAL Status

*Last updated: 2026-12-30 (branch `m4b-recovery-resolve`, PR targeting `main`).*

## Done

- **M0 — Scaffolding (`main`, `1abf721`):** `go.mod` (`github.com/thisaruRasanjana/agentwal`, Go `1.26.1`, stdlib only), `.gitignore`, `.github/workflows/ci.yml` (`go vet`, `staticcheck`, `go test -race`), `docs/ARCHITECTURE.md`, ADRs `0001`–`0005`, package skeleton.
- **M1 — Event log (`main`, PR #1 `1eda583`):** `internal/eventlog` with `[length u32 | crc32c u32 | payload]` framing, Castagnoli CRC32C, segment header with its own CRC32C, 64 MiB default rotation, contiguous `seq` verification, tail-only repair (including deleting incomplete/zeroed trailing segment headers + dir `fsync`), sync modes, fault-injecting `FS`, fatal `fsync`/write poisoning, `MemoryLog`, lock-free `Verify`/`ReadAll`, and fuzz targets (`FuzzReadLog`, `FuzzReadArbitrary`).
- **M2 — Blob store, events, reducer (`main`, PR #2 `42c0e00`):** `internal/blobstore`, `internal/events` (14 event types, per-event `schema_version`, fixed-point `TemperatureBPS`/`CostMicros`, `UseNumber`, RFC 8785-style canonical JSON/hash, fail-closed `NormalizeEffectClass`), and `internal/state` (pure `Apply`/`Fold`, clock-free `Decide`, AST import-ban test, position-ordered parallel tool flushing, golden tests).
- **M3 — Engine happy path (`main`, PR #3 `3e018b7`):** `internal/llm`, `internal/tools` (`calc`, `fs_read`, `fs_write`), `internal/obs` (timeline for all 14 event types), `internal/engine` (`Run`, atomic `meta.json`, > 4 KiB blob offloading, engine-assigned `call_id`/`idempotency_key`, atomic batch intents, deterministic budgets, per-session deadline, `LoadEnvelopes`, `VerifyRun`), and `cmd/agentwal` (`run`, `inspect`, `verify-log`).
- **PRs #4, #5, #6 + cancel-after-success fix (`main`, PR #7 `694456f`):** `AgentConfig.Tools` allowlist, `flock` + `IsLocked`, `engine.Resume`, parent ctx handling (recording tool success before returning cancelled parent ctx error), risky per-tool timeout stop, atomic `ErrRunExists`.
- **M4b — Recovery, `ledger_append`, `Resolve`, retries (branch `m4b-recovery-resolve`, PR open targeting `main`):**
  - Added `run_needs_attention` event type (15 event types total: schema entry, reducer case, golden test, `obs` `inspect` rendering) so `needs_attention` survives restarts and appears in `inspect`.
  - Fixed `state.Apply` (`ToolCallIntended`, `ToolCallFinished`, and `ResolveRetry`) so `needs_attention` stays active while any call is in doubt and clears cleanly when the last in-doubt call is reconciled, re-intended, or resolved (replay-deterministic).
  - Fixed `engine.doExecuteTools` so a retryable error from a `Reconcilable` tool on its **final attempt** still runs `Reconcile` before recording a terminal result (found → `reconciled: true`; not found → terminal error; reconcile error → `run_needs_attention`).
  - Fixed `state.Decide` so retryable errors auto-retry only for `Pure`/`Idempotent` (and return `ActionWait` while pending step calls remain unresolved).
  - Added `internal/tools/ledger.go` (`ledger_append`, `Reconcilable`): file lock (`flock`), counts only complete newline-terminated JSON lines, repairs a torn trailing line before appending, deduplicates by `idempotency_key`.
  - Added `engine.Resolve` (validates required fields, preserves `IdempotencyKey` on `retry`, returns remaining in-doubt call IDs).
  - Updated `engine.Resume` & `engine.doExecuteTools`: retries `Reconcile` with backoff for `Reconcilable` calls (including persisted `CallInDoubt` and retryable `CallFinished` calls — never falling through to `Execute`), reports **all** unresolved call IDs, routes `AtMostOnce` retryable errors and unknown-outcome timeouts to persisted `run_needs_attention`, and auto-retries `Pure`/`Idempotent` up to `max_attempts`.
  - Latest run: `go vet ./...` and `go test -race -count=1 ./...` passed across all packages.
- **Doc alignment & ADR 0006 (`m3-engine-happy`):**
  - Restored Go-specific rules in `AGENTS.md` and added build/run/test commands.
  - Standardized on **M0–M7** from `docs/ARCHITECTURE.md` plus **M8: Rules**.
  - Updated `docs/verification.md` (`run_id` & `format_version` in segment header, `EffectClass` kept, canonical JSON tool-arg matching, `Broken`/`Changed`/`Same` as a later layer on hash diff, resolved open questions).
  - Added `docs/adr/0006-secret-redaction-before-write.md` (implement before M5 real provider or network/shell tools).
  - Documented framing limitation (last-segment middle-record `length` bit flip) and CLI flag order (flags before `<run_id>`).

## Next

1. Review & merge the **M4b PR** (`m4b-recovery-resolve` → `main`).
2. **M4c:** `internal/failpoint` hooks + subprocess crash matrix + 5-minute fuzz soak.
3. **Before freezing log v1:** record provider-returned model ID on `LLMResponded` and `tool_version` on `ToolCallIntended`/`RequestedToolCall`.
4. **M5:** implement secret redaction (ADR 0006) before Anthropic adapter, YAML config, `resume`, `ls`, `resolve`.
5. **M6–M8:** replay (verify + exact + changed) & fork & hash diff (+ later `Broken`/`Changed`/`Same` layer), `stats`/benchmarks/demo, tool-call rules & rule-decision events (M8).

## Open questions

- None blocking M3 or M4a. (Rule-decision event schemas are intentionally deferred to M8; `model_version`/provider-returned model ID and `tool_version` are tracked as pre-v1-freeze items.)
- Minor note: `LLMResponded.ResponseRef` currently stores `{"text": ...}` only while tool calls live in `LLMResponded.ToolCalls`.
