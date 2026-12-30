# AgentWAL Status

*Last updated: 2026-12-30 (branch `m4c-failpoints-crash-matrix`, PR targeting `main`).*

## Done

- **M0 — Scaffolding (`main`, `1abf721`):** `go.mod` (`github.com/thisaruRasanjana/agentwal`, Go `1.26.1`, stdlib only), `.gitignore`, `.github/workflows/ci.yml` (`go vet`, `staticcheck`, `go test -race`), `docs/ARCHITECTURE.md`, ADRs `0001`–`0005`, package skeleton.
- **M1 — Event log (`main`, PR #1 `1eda583`):** `internal/eventlog` with `[length u32 | crc32c u32 | payload]` framing, Castagnoli CRC32C, segment header with its own CRC32C, 64 MiB default rotation, contiguous `seq` verification, tail-only repair (including deleting incomplete/zeroed trailing segment headers + dir `fsync`), sync modes, fault-injecting `FS`, fatal `fsync`/write poisoning, `MemoryLog`, lock-free `Verify`/`ReadAll`, and fuzz targets (`FuzzReadLog`, `FuzzReadArbitrary`).
- **M2 — Blob store, events, reducer (`main`, PR #2 `42c0e00`):** `internal/blobstore`, `internal/events` (14 event types, per-event `schema_version`, fixed-point `TemperatureBPS`/`CostMicros`, `UseNumber`, RFC 8785-style canonical JSON/hash, fail-closed `NormalizeEffectClass`), and `internal/state` (pure `Apply`/`Fold`, clock-free `Decide`, AST import-ban test, position-ordered parallel tool flushing, golden tests).
- **M3 — Engine happy path (`main`, PR #3 `3e018b7`):** `internal/llm`, `internal/tools` (`calc`, `fs_read`, `fs_write`), `internal/obs` (timeline for all 14 event types), `internal/engine` (`Run`, atomic `meta.json`, > 4 KiB blob offloading, engine-assigned `call_id`/`idempotency_key`, atomic batch intents, deterministic budgets, per-session deadline, `LoadEnvelopes`, `VerifyRun`), and `cmd/agentwal` (`run`, `inspect`, `verify-log`).
- **PRs #4, #5, #6 + cancel-after-success fix (`main`, PR #7 `694456f`):** `AgentConfig.Tools` allowlist, `flock` + `IsLocked`, `engine.Resume`, parent ctx handling (recording tool success before returning cancelled parent ctx error), risky per-tool timeout stop, atomic `ErrRunExists`.
- **M4b — Recovery, `ledger_append`, `Resolve`, retries (`main`, PR #8 `6b08019`):** `run_needs_attention` event, reducer-level `needs_attention` clearing, `ledger_append` with `flock` + complete-line scanning + torn-line repair, `engine.Resolve`, `Reconcile` with backoff (including final retryable attempt), effect-aware auto-retries.
- **M4c — Failpoints, crash matrix, 5-minute fuzz soak (branch `m4c-failpoints-crash-matrix`, PR open targeting `main`):**
  - `internal/failpoint`: build-tag gated (`failpoint_off.go` under `!failpoints` is a zero-cost no-op verified by `TestFailpointsInactiveInNormalBuild`; `failpoint_on.go` under `failpoints` hard-exits with code `137`).
  - `ErrNoRunStarted` guard in `Resume` and `Resolve` (checked read-only before opening/writing WAL; tested for missing dir, empty dir, and non-`run_started` first event).
  - Failpoint hooks across `eventlog`, `blobstore`, `engine.Run`, `engine.Resume`, and `engine.Resolve`.
  - `internal/engine/crash_matrix_test.go` (`//go:build failpoints`): loops `AGENTWAL_FAILPOINT_HIT=1,2,3...` until each child exits `0`, asserting exit code `137` for every crash (**55 total crash points** across 16 failpoints: `Run` 48 hits across 9 failpoints, `Resume` 4 hits, `Resolve` 3 hits), repairing torn tails before choosing the scripted response (failing loudly on any other load error), asserting `VerifyRun`, final status (`completed` or persisted `needs_attention` with `>= 1` call), **replayed state == returned `Resume` state**, `<= 1` ledger/`AtMostOnce` effect per key (and **exact 1** when `ToolCallFinished` succeeded), and never resolving `AtMostOnce` with `retry`.
  - Scope note documented in `docs/ARCHITECTURE.md` and `README.md`: `os.Exit(137)` retains OS page-cache writes, so this proves recovery from **process crashes**, **not power loss** (including for `before_sync` failpoints).
  - CI updated (`.github/workflows/ci.yml`) to also run `go test -tags failpoints -race ./...`.
  - **Verification:** `go vet ./...`, `go vet -tags failpoints ./...`, `go test -race -count=1 ./...`, and `go test -tags failpoints -race -count=1 ./...` (55/55 crash points in 28.32s) all passed.
  - **Fuzz soak:** `FuzzReadLog` **354,689 execs** in 5m0s (62 total corpus entries) **PASS**; `FuzzReadArbitrary` **62,056 execs** in 1m0s (69 total corpus entries) **PASS**.
- **Doc alignment & ADR 0006 (`m3-engine-happy`):**
  - Restored Go-specific rules in `AGENTS.md` and added build/run/test commands.
  - Standardized on **M0–M7** from `docs/ARCHITECTURE.md` plus **M8: Rules**.
  - Updated `docs/verification.md` (`run_id` & `format_version` in segment header, `EffectClass` kept, canonical JSON tool-arg matching, `Broken`/`Changed`/`Same` as a later layer on hash diff, resolved open questions).
  - Added `docs/adr/0006-secret-redaction-before-write.md` (implement before M5 real provider or network/shell tools).
  - Documented framing limitation (last-segment middle-record `length` bit flip) and CLI flag order (flags before `<run_id>`).

## Next

1. Review & merge the **M4c PR** (`m4c-failpoints-crash-matrix` → `main`) to complete M4.
2. **Before freezing log v1:** record provider-returned model ID on `LLMResponded` and `tool_version` on `ToolCallIntended`/`RequestedToolCall`.
3. **M5:** implement secret redaction (ADR 0006) before Anthropic adapter, YAML config, `resume`, `ls`, `resolve`.
4. **M6–M8:** replay (verify + exact + changed) & fork & hash diff (+ later `Broken`/`Changed`/`Same` layer), `stats`/benchmarks/demo, tool-call rules & rule-decision events (M8).

## Open questions

- None blocking M3 or M4a. (Rule-decision event schemas are intentionally deferred to M8; `model_version`/provider-returned model ID and `tool_version` are tracked as pre-v1-freeze items.)
- Minor note: `LLMResponded.ResponseRef` currently stores `{"text": ...}` only while tool calls live in `LLMResponded.ToolCalls`.
