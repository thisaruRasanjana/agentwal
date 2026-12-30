# agentwal

[![CI](https://github.com/thisaruRasanjana/agentwal/actions/workflows/ci.yml/badge.svg)](https://github.com/thisaruRasanjana/agentwal/actions/workflows/ci.yml)
![Go 1.26.1](https://img.shields.io/badge/Go-1.26.1-00ADD8?logo=go&logoColor=white)
![Zero Dependencies](https://img.shields.io/badge/dependencies-stdlib%20only-2E8B57)

A crash-safe durable execution engine for AI agents in Go.

`agentwal` runs an LLM agent loop (model call → tool calls → repeat) while recording every step in an append-only, CRC32C-checksummed write-ahead log (WAL). A run can be killed at any instant and resumed without redoing completed work or blindly repeating side effects. The same log powers deterministic replay, run forking, diffing, and observability.

> **Project status:** Active development. M0 (scaffold/CI), M1 (`internal/eventlog`), and M2 (`internal/blobstore`, `internal/events`, `internal/state`) are merged on `main`. M3 (engine happy path, scripted provider, built-in tools, `run`/`inspect`/`verify-log` CLI) is ready for review on branch `m3-engine-happy`. Recovery/crash matrix, Anthropic adapter, replay/fork/diff, polish, and rules are planned (M4–M8).

---

## Guarantees & Non-Goals

**v1 guarantees**

- A completed LLM call or tool call is never executed again on resume.
- A tool call interrupted mid-flight is handled according to its declared **effect class**—never blindly retried.
- The event log is the single source of truth. All run state is derived from it by a pure, clock-free reducer.
- A torn write at the tail of the last segment is detected and repaired. Corruption anywhere else stops the run loudly.
- Blobs referenced by events are durably stored before the event is appended and SHA-256 verified on every read.

**Non-goals in v1**

- Distributed workers, multi-tenancy, a web UI, GPU workloads, or a workflow DSL.
- Exactly-once effects on arbitrary external systems (handled instead via explicit tool effect classes).
- Persisting partial streamed tokens (only complete responses are recorded).
- Snapshots and blob garbage collection (blobs are content-addressed and shared across runs and forks).

---

## Architecture

```text
  CLI / library API
         |
    +----v---------------------------+
    |            Engine              |
    |  state  = Fold(log)            |
    |  action = Decide(state) (pure) |
    +----+-----------+----------+----+
         |           |          |
    append/read   complete()   execute()
         |           |          |
   +-----v----+ +----v-----+ +--v-----------+
   | EventLog | | Provider | | ToolRegistry |
   |  (WAL)   | |  (LLM)   | | effect class |
   +-----+----+ +----------+ +--+-----------+
         |                     |
   +-----v-----+          (later) Sandbox
   | BlobStore |
   +-----------+

  Derived views over the log: reducer, inspect, stats, replay, fork, diff
```

- **Pure core:** `internal/state` cannot import `time`, `math/rand`, `crypto/rand`, `os`, `net`, `io`, `io/fs`, `path/filepath`, or `syscall` (enforced by a unit test inspecting the AST imports).
- **Clock-free decisions:** Deterministic budgets (`max_steps`, `max_tokens`, `max_cost`) run inside `Decide(state)` using recorded usage and call-time cost. Wall-clock session deadlines are enforced outside `Decide` by the engine, starting fresh on each `resume`.
- **Atomic step intents:** All tool-call intents for a step are written in a single CRC-framed record and `fsync`ed before any tool starts executing.

---

## Tool Effect Classes

Because exactly-once external execution is impossible in general, every tool declares an effect class. Undeclared or unknown classes default to **`AtMostOnce`** (fail closed).

| Class | Meaning | Recovery behavior on an in-doubt call |
| --- | --- | --- |
| `Pure` | No side effects | Safe to re-run freely |
| `Idempotent` | Repeating yields the same final effect | Safe to re-run with the same idempotency key |
| `Reconcilable` | Non-idempotent, but can check whether it took effect | Calls `Reconcile`; records result with `reconciled: true` if found, retries `Reconcile` with backoff then enters `NeedsAttention` on error—never falls through to `Execute` |
| `AtMostOnce` | Non-idempotent and uncheckable (default) | Enters `NeedsAttention` until an operator runs `resolve` |

Idempotency keys are derived from `(run_id, engine_call_id)` (where `call_id` is assigned from step and position, independent of provider IDs) and stay stable across retries of the same logical call.

---

## Storage Format

```text
data/
  runs/<run_id>/
    LOCK                 flock writer lock (never deleted or renamed)
    meta.json            immutable metadata (written via temp + fsync + rename + dir fsync)
    segment-000001.wal   rotated at 64 MiB (configurable)
  blobs/<aa>/<sha256>    content-addressed store, shared across runs and forks
```

- **Segment header:** `[magic "AWAL" | version u16 | flags u16 | first_seq u64 | run_id_len u16 | run_id | header_crc32c u32]`
- **Record framing:** `[length u32 | crc32c u32 | payload bytes]` (little-endian, Castagnoli CRC32C, default 16 MiB payload cap).
- **Schema versioning:** JSON envelopes carry a per-event-type `schema_version` independent of the segment format version.
- **Canonical hashing:** `request_hash` uses SHA-256 over RFC 8785-style canonical JSON (sorted keys, no whitespace, HTML escaping disabled, `UseNumber`).
- **Tail-only repair:** On recovery, a torn last record is truncated and an incomplete/zeroed trailing segment header is deleted (with parent directory `fsync`). Any corruption elsewhere is fatal.
- **Process crash vs. power loss:** Failpoint crash tests use `os.Exit(137)`, which retains OS page-cache (unsynced) writes. That proves recovery from **process crashes**, **not power loss** — including for the `before_sync` failpoints.

> **Framing note:** In `[length | crc32c | payload]` framing, a bit flip in a middle record's `length` field inside the *last* segment that leaves `remaining < length <= MaxRecordSize` is byte-for-byte indistinguishable from a torn write of a larger record. Flips in non-last segments, segment headers, or middle-record CRCs/payloads are always fatal; length flips either fail loudly or truncate to a strictly valid prefix, never returning a damaged record.

---

## Core Invariants

1. **Write-ahead:** `ToolCallIntended` is durable before any tool starts executing.
2. **Result before use:** An LLM response or tool result is durable before influencing later decisions or effects.
3. **Blob before event:** A blob is durable before any event referencing it is appended.
4. **Pure reducer:** State is a function of events only—no clock, randomness, or IO in `internal/state`.
5. **Single writer:** One process holds `LOCK` for the entire time it appends.
6. **Append-only:** Sequence numbers are contiguous from `1`; records are never rewritten.
7. **Tail repair only:** Truncation occurs only at the tail of the last segment; corruption elsewhere is fatal.
8. **`fsync` failure is fatal:** Any `fsync` error poisons the handle and is never retried.
9. **No blind retry:** In-doubt tool calls are retried only if their effect class allows it.
10. **Stable idempotency key:** Constant across all attempts of one logical call.

---

## Roadmap & Status

| Milestone | Scope | Status |
| --- | --- | --- |
| **M0** | Scaffolding, `go.mod`, CI (`go vet`, `staticcheck`, `go test -race`), `AGENTS.md`, ADRs | Done (`main`) |
| **M1** | `internal/eventlog`: framing, CRCs, tail repair, rotation, sync modes, `Verify`, fuzz targets | Done (`main`, PR #1) |
| **M2** | `internal/blobstore`, `internal/events`, canonical JSON, `internal/state` reducer & import ban | Done (`main`, PR #2) |
| **M3** | Engine happy path, scripted provider, `calc` & `fs` tools, budgets, `run`/`inspect`/`verify-log` CLI | PR open (`m3-engine-happy`) |
| **M4** | Run lock, recovery by effect class, `ledger_append` proof tool, failpoints, crash matrix | Planned |
| **M5** | Secret redaction (ADR 0006), Anthropic adapter, retries, YAML config, `resume`, `ls`, `resolve` | Planned |
| **M6** | `replay` (verify & `--until`), `fork`, `diff` with CI exit codes | Planned |
| **M7** | `stats`, sync-mode benchmarks, end-to-end crash/resume/fork/diff demo | Planned |
| **M8** | Tool-call rules (`allow`, `block`, `require_approval`), live & post-run, rule-decision events | Planned |

---

## Running Checks & Fuzz Tests

Requires **Go 1.26.1+**. Zero external dependencies.

```sh
# Vet and run tests with the race detector
go vet ./...
go test -race ./...

# Optional: static analysis (also runs in CI)
staticcheck ./...

# Fuzz the WAL reader with valid seeded logs (multi-segment + cap boundary)
go test -fuzz=FuzzReadLog -fuzztime=5m ./internal/eventlog

# Fuzz the WAL reader with arbitrary bytes
go test -fuzz=FuzzReadArbitrary -fuzztime=1m ./internal/eventlog
```

---

## CLI (M3–M8)

With Go's stdlib `flag` parser, flags go **before** positional arguments (e.g., `agentwal inspect --json <run_id>`). Currently implemented in M3: `run` (scripted provider), `inspect`, and `verify-log`. The remaining commands are planned for M4–M8.

```sh
agentwal run --config agent.yaml --task "<text>"
agentwal resume <run>
agentwal inspect <run> [--json]
agentwal ls
agentwal resolve <run> <call> --succeeded --result "<text>" | --failed --error "<msg>" | --retry [--note "<text>"]
agentwal replay <run> [--until <seq>]
agentwal fork <run> --at <seq> [--model <model>] [--system <file>]
agentwal diff <run-a> <run-b>
agentwal verify-log <run>
agentwal stats <run>
```

Read-only commands (`inspect`, `ls`, `stats`, `verify-log`) take no writer lock. While `LOCK` is held, they treat a partial tail as an in-progress write rather than corruption, and `verify-log` reports the lock state.

---

## Repository Layout

```text
cmd/agentwal/        CLI entry point
internal/
  eventlog/          framing, segments, CRCs, tail repair, sync modes, Verify, MemoryLog
  blobstore/         content-addressed SHA-256 blob store
  events/            event types, per-event schema versions, codec, canonical JSON
  state/             pure RunState reducer and clock-free Decide (no IO)
  engine/            run loop, recovery, run lock, session deadlines
  tools/             Tool interface, effect classes, registry, built-in tools
  llm/               Provider interface, scripted and Anthropic adapters
  replay/            determinism verification, fork, diff
  obs/               timeline rendering, stats, cost summaries
  sandbox/           process isolation for shell_exec (post-v1 core)
  failpoint/         named crash hooks (no-ops in production builds)
docs/
  ARCHITECTURE.md    full specification
  adr/               architecture decision records
AGENTS.md            engineering rules and invariants for coding agents
```

---

## Documentation

- [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) — full architecture specification and build plan
- [docs/verification.md](docs/verification.md) — replay, comparison, and rules
- [docs/STATUS.md](docs/STATUS.md) — current milestone status and next steps
- [AGENTS.md](AGENTS.md) — engineering rules and invariants for coding agents
- Architecture Decision Records (`docs/adr/`):
  - [0001: Clock-free `decide(state)` and per-session deadlines](docs/adr/0001-clock-free-decide-per-session-deadline.md)
  - [0002: Atomic batch tool intents](docs/adr/0002-atomic-batch-tool-intents.md)
  - [0003: Effect classes and fail-closed recovery](docs/adr/0003-effect-classes-and-fail-closed.md)
  - [0004: Engine-assigned call IDs](docs/adr/0004-engine-assigned-call-ids.md)
  - [0005: Canonical JSON hashing and recorded cost](docs/adr/0005-canonical-json-and-recorded-cost.md)
  - [0006: Secret redaction before persistence](docs/adr/0006-secret-redaction-before-write.md)
