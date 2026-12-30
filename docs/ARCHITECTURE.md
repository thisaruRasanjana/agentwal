# agentwal: a durable execution engine for AI agents

*Architecture and build plan. Working name agentwal, rename freely. Written to be handed to agentic coding tools together with the AGENTS.md rules file in section 15.*

## 1. Purpose and scope

agentwal is a Go library and CLI that runs an LLM agent loop (model call, tool calls, repeat) while recording every step in an append-only, checksummed event log. A run can be killed at any instant and resumed without redoing finished work or duplicating side effects. The same log powers replay, forking, diffing and observability.

**Guarantees in v1**

- A completed LLM call or tool call is never executed again on resume.
- A tool call interrupted mid-flight is handled according to its declared effect class, never blindly retried.
- The log is the single source of truth. All run state is derived from it.
- A torn write at the tail of the log is detected and repaired. Any other corruption stops the run loudly.

**Non-goals**

- Distributed workers, multi-tenancy, a web UI, GPU work, a workflow DSL.
- Exactly-once effects on arbitrary external systems. That is impossible in general, so each tool declares one of: safe to repeat, checkable, or at-most-once (section 6).
- Persisting partial streamed tokens. Only complete responses are recorded. An interrupted stream is simply requested again.
- Snapshots. Runs are short, so folding a few hundred events is cheap. Add snapshots only if profiling demands it.
- Blob garbage collection. Blobs are shared across runs and forks, so v1 never deletes them.

## 2. Core idea

Event sourcing plus write-ahead intent. The state of a run (message history, pending calls, budgets) is a pure function of its event log. The engine repeatedly decides the next action from state, durably records the intent, performs the effect, then durably records the result. Recovery is the same procedure every time: fold the log, find whatever was in flight, resolve it, continue.

```
  CLI / library API
         |
    +----v---------------------------+
    |            Engine              |
    |  state  = fold(log)            |
    |  action = decide(state)  (pure)|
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

## 3. Run loop and write-ahead protocol

**The loop**

1. Fold the log into RunState.
2. decide(state) returns one of: CallLLM, RunTools(calls), Finish, Fail, Wait. It is pure.
3. CallLLM: append LLMRequested, call the provider, append LLMResponded and sync.
4. RunTools: append one batch record containing all intents for the step and sync once (atomic via CRC framing). Only then start executing. Append and sync ToolCallFinished as each call completes. Retries are appended as single-call intent records.
5. Deterministic budgets (max steps, max tokens, max cost) are checked inside decide, since they derive from recorded usage and cost, so exceeding one is itself a logged event.
6. The wall-clock deadline is enforced outside decide by the engine using a per-session context deadline (each `resume` starts a fresh one, so time spent paused in NeedsAttention never consumes the budget). When it trips, the engine logs DeadlineExceeded and stops the run in a resumable state.

**Sync policy.** Sync after every intent, result and terminal event. Everything else may be buffered. A configurable mode (always, batch, none) exists for benchmarks and tests. Default is always.

**Recovery on resume**

1. Take the run lock (flock on the LOCK file in the run directory). One writer per run. Never delete or rename the LOCK file.
2. Scan segments and validate every frame and CRC, including each segment header's CRC. If the tail of the last segment is torn, truncate to the last valid record. If the last segment has a torn or incomplete header and holds no valid records, delete it and fsync the run directory. Corruption anywhere else is fatal.
3. Fold to RunState. Append RunResumed (recording the new session's deadline config).
4. For each tool call with an intent but no result (in doubt), apply the effect-class policy from section 6.
5. For an LLMRequested with no LLMResponded or LLMFailed, issue the request again. This costs tokens but is always safe. Recompute the request hash and compare it to the logged one. A mismatch means code or config drift: raise NondeterminismError and let the operator choose abort or fork.
6. Continue the loop.

## 4. Storage format

**Directory layout**

```
data/
  runs/<run_id>/
    LOCK
    meta.json            immutable: created time, config hash, parent run and fork point
    segment-000001.wal
  blobs/<aa>/<sha256>    content-addressed, shared by all runs
```

**Record framing** (little endian):

```
[ length u32 | crc32c u32 | payload bytes ]
```

The CRC is CRC32C (Castagnoli) over the payload. A reader rejects any length above a hard cap (for example 16 MiB) as corruption, so a flipped length bit cannot cause a giant allocation. A short read or CRC mismatch at the tail of the last segment is a torn write. The same thing anywhere else is corruption.

> **Framing limitation:** In `[length u32 | crc32c u32 | payload]` framing, a bit flip in a middle record's `length` field inside the *last* segment that leaves `remaining < length <= MaxRecordSize` is byte-for-byte indistinguishable from a torn write of a larger record. Flips in non-last segments, segment headers, or middle-record CRCs/payloads are always fatal; length flips either fail loudly or truncate to a strictly valid prefix, never returning a damaged record.

Each segment starts with a header: magic bytes, segment format version, run id, first seq, and its own CRC32C. Segments rotate at 64 MiB. Sequence numbers are contiguous from 1 across segments, and the reader verifies this.

The payload in v1 is a JSON envelope with fields seq, type, schema\_version, ts and payload. `schema_version` is per event type and independent of the segment format version. JSON keeps logs inspectable with plain tools. ts is wall-clock time for humans only and is never read by the reducer. Binary encoding can replace JSON later behind the same interface.

**Blob store.** Tool arguments, tool results and LLM request and response bodies above roughly 4 KiB are stored as blobs and referenced by SHA-256. Write blobs to a temp file, fsync, rename, then fsync the directory. A blob must be durable before any event that references it is appended. Verify the SHA-256 on every blob read and during `verify-log`, so silent bit-rot cannot bypass the WAL's CRC protection.

**meta.json atomicity.** Write `meta.json` using the same temp file, fsync, rename, then directory fsync sequence as blobs.

**fsync rules.** Fsync the parent directory after creating a segment, removing an incomplete trailing segment, or renaming a blob or `meta.json`. If fsync returns an error, treat it as fatal for the run and do not retry, because the kernel may already have dropped the dirty pages.

**Event catalogue**

- RunStarted: task, full agent config and its hash, model, limits. For forks: parent run id and fork seq.
- RunResumed: marks the start of a new execution session after a crash, pause or NeedsAttention resolution (and starts a fresh session deadline).
- LLMRequested: step, request hash, request blob ref.
- LLMResponded: step, response blob ref, stop reason, token usage, computed cost, latency, provider attempt count. *(Before freezing log v1: also record the provider-returned model ID.)*
- LLMFailed: step, error class, status code, attempts, latency, retryable flag. Exhausted transient retries leave the run resumable; a non-retryable error leads to RunFailed.
- ToolCallIntended: one atomic batch record for all tool calls in a step (or a single-call record on retry). Each entry carries engine-assigned call id (from step and position), provider call id, step, tool name, args ref, effect class, idempotency key, attempt number. *(Before freezing log v1: also record `tool_version`.)*
- ToolCallFinished: call id, attempt, status (ok or error), retryable flag, reconciled flag (true if recovered via Reconcile, excluded from latency stats), result ref, duration.
- ToolCallResolved: call id, operator decision (succeeded, failed, retry), and payload: for succeeded, required operator-supplied result text (passed to the model explicitly marked as operator-supplied); for failed, an error message; for retry, an override note (engine increments attempt and reuses the same idempotency key).
- ForkPoint: marks where a forked run diverges from its parent and carries the override config and its hash.
- BudgetExceeded (step, token or cost budget).
- DeadlineExceeded (per-session wall-clock deadline enforced by the engine).
- RunCompleted, RunFailed, RunCancelled.

## 5. State reducer and decide

RunState holds: status, step counter, message history, the pending LLM request if any, a map of call id to call state (intended, finished, in doubt, resolved), usage totals and limits.

- Apply(state, event) returns the next state. It is pure and total over known event types. An event type from a newer per-event `schema_version` is an error, never silently ignored.
- Result events for parallel tool calls may arrive in any order. Messages sent to the model are assembled in the order the model emitted the calls, never in completion order.
- decide(state) is deterministic and takes no clock input. No time.Now, no randomness, no IO, no map iteration order dependence (sort keys). Wall-clock deadlines are enforced outside decide by the engine.
- Because a step's intents are written as one framed record, a partial intent batch cannot occur on a crash. (If a future format ever splits intents across records, the reducer can derive the expected call set from LLMResponded and emit any missing intents before execution.)
- The state package must not import time, math/rand, os or net. Enforce this with a lint rule or a test that inspects imports.

## 6. Tools and effect classes

Every tool declares an effect class. This is the heart of correctness after a crash.

- **Pure**: no side effects. Re-run freely.
- **Idempotent**: repeating gives the same final effect (write a file with given content, an HTTP PUT). Re-run freely with the same idempotency key.
- **Reconcilable**: not idempotent, but the tool can check whether a call took effect. On an in-doubt call the engine invokes Reconcile, then either records the found result (with `reconciled: true`, excluded from latency stats) or re-executes. If Reconcile itself errors, retry with backoff, then enter NeedsAttention—never fall through to Execute.
- **AtMostOnce**: not idempotent and not checkable. On an in-doubt call the run enters NeedsAttention and waits for the operator to run agentwal resolve. This is the default for any tool that does not declare a class, so the system fails closed.

**Interface sketch**

```go
type Tool interface {
    Spec() ToolSpec // name, JSON schema, effect class, timeout, retry policy
    Execute(ctx context.Context, call Call) (Result, error)
}

type Reconciler interface {
    Reconcile(ctx context.Context, call Call) (Result, bool, error)
}
```

The engine assigns each tool call its own `call_id` from step and position, and stores the provider's call id separately (avoiding collisions if a provider emits duplicate ids). The idempotency key is a hash of run id and the engine-assigned call id. It stays the same across retries of the same logical call, and tools that talk to external services forward it.

Retries: each attempt is its own single-call ToolCallIntended and ToolCallFinished pair, so the log shows every attempt. A failed attempt marked retryable is followed by a new intent with attempt plus one, after backoff.

**Built-in tools for v1**

- calc (Pure).
- fs\_read (Pure, confined to a working directory).
- fs\_write (Idempotent, confined to a working directory). Note: under parallel execution, concurrent writes to the same path must be serialized or ordered so recovery cannot regress a later write.
- http\_get (Idempotent, host allowlist, response size cap).
- ledger\_append (Reconcilable): appends a line containing the idempotency key to a local effects ledger. Reconcile scans the ledger for the key. This tool exists to prove, in tests and in the demo, that no effect is duplicated after a crash.
- shell\_exec (AtMostOnce): added late, and only inside a sandbox.

## 7. LLM provider layer

```go
type Provider interface {
    Complete(ctx context.Context, req Request) (Response, error)
}
```

- The request hash is SHA-256 over RFC 8785-style canonical JSON (sorted keys, no insignificant whitespace, no HTML escaping, decoded with `UseNumber`) of model, system prompt, messages, tool specs and parameters. Keep floats out of hashed structures where possible (for example, store temperature as a fixed-point value).
- Adapters: scripted (returns pre-programmed responses, used by almost every test), anthropic (Messages API, non-streaming in v1, official Go SDK or plain net/http), and later a replay provider that serves responses from a log.
- Transient failures (429, 5xx, network) are retried inside the adapter with exponential backoff and jitter, honouring Retry-After. On success, only the final attempt count and computed cost are logged on LLMResponded. On exhausted transient retries or non-retryable errors, LLMFailed is logged (step, error class, status code, attempts, latency, retryable); exhausted transient retries leave the run resumable, while non-retryable errors transition to RunFailed.

## 8. Replay, fork and diff

**Replay (verify mode).** Re-fold the log. For every LLMRequested, rebuild the request from reconstructed state, recompute the hash and compare with the logged one. No live effects happen. A mismatch is reported with the seq and the differing field. Use it to check whether a change to agent logic breaks old runs, and to debug. With --until N it prints the state as of seq N.

**Fork.** Refuse to fork at a seq with in-doubt calls (resolve them first). Creates a new run whose segment headers carry the new run id and whose log contains events 1..N copied verbatim (same seq numbers, blobs shared by hash), followed by a ForkPoint event carrying the override config and its hash. The fork then continues live, optionally with a different model, system prompt or tool set. Copying keeps each log self-contained and keeps diffs aligned by seq. New calls in the fork derive idempotency keys from the fork's run id, so they cannot collide with the parent's.

**Diff.** Align two runs by logical step and logical call order within the step. For each aligned item compare the request hash, response hash, tool names and args hashes, and final result hashes, and report retry-count deltas. Output the first divergence with a field-level diff of the differing item, then totals: steps, tokens, recorded cost, latency, tool errors. Exit non-zero when the runs diverge so it works in CI.

## 9. Observability

Everything is derived from the log, nothing is instrumented separately.

- inspect: a timeline with seq, time, event type, a short summary and durations (derived from intent and result pairs).
- stats: tokens in and out, cost (from recorded LLMResponded cost, with price table lookup only for unrecorded/legacy data or estimation), step count, tool latency p50 and p99 (excluding `reconciled: true` entries).
- Operational logging through log/slog.
- Later: export spans to OpenTelemetry, synthesised from intent and result pairs.

## 10. CLI and configuration

```
agentwal run --config agent.yaml --task <text>      start a run, prints the run id
agentwal resume <run>                               continue after a crash or pause
agentwal inspect <run> [--json]                     timeline of events
agentwal ls                                         runs with status
agentwal resolve <run> <call> --succeeded --result <text> | --failed --error <msg> | --retry [--note <text>]
agentwal replay <run> [--until <seq>]               verify determinism, no live effects
agentwal fork <run> --at <seq> [--model m] [--system file]
agentwal diff <run-a> <run-b>                       first divergence plus totals
agentwal verify-log <run>                           framing, header/record CRCs, blob SHA-256, seq continuity, lock state
agentwal stats <run>                                tokens, cost, latency
```

Read-only commands (`inspect`, `ls`, `stats`, `verify-log`) take no writer lock. If the run lock is currently held, they treat a partial tail as an in-progress write rather than corruption, and `verify-log` explicitly reports the lock state. Note: the Go stdlib `flag` parser requires flags **before** positional arguments (for example, `agentwal inspect --json <run_id>`).

```
model: <model id>
system: prompts/research.md
tools: [calc, fs_read, fs_write, ledger_append]
limits:
  max_steps: 30
  max_tokens: 200000
  max_cost: 5.00
  deadline: 10m
log:
  sync: always
  segment_mb: 64
tool_defaults:
  timeout: 30s
  max_attempts: 3
```

Run lifecycle: Created, Running, then one of Completed, Failed, Cancelled, Paused (resumable after DeadlineExceeded or exhausted retryable LLMFailed), or NeedsAttention (an in-doubt call is waiting for resolve).

## 11. Package layout

```
agentwal/
  cmd/agentwal/        CLI entry point
  internal/
    eventlog/          framing, segments, CRC, tail repair, fsync policy, Log interface
    blobstore/         content-addressed store
    events/            event types, schema versions, codec
    state/             RunState, Apply, decide (pure, no IO)
    engine/            run loop, recovery, run lock, budgets
    tools/             Tool interface, registry, effect classes, built-in tools
    llm/               Provider interface, anthropic adapter, scripted provider
    replay/            verify, fork, diff
    obs/               timeline rendering, stats, cost table
    sandbox/           later: process isolation for shell_exec
    failpoint/         named crash points, no-ops in production builds
  docs/
    ARCHITECTURE.md    this document
    adr/               one short file per design decision
  AGENTS.md
```

The eventlog package exposes a Log interface (Append, Sync, Read from seq, Close) with two implementations: file-backed and in-memory. The in-memory one keeps most tests fast. A RunIndex interface (run id, status, timestamps) can start as a simple file and later be backed by your own Go key-value store.

## 12. Invariants

These are the rules that make the engine correct. Give them to every agent session and check them yourself in every review.

1. **Write-ahead.** ToolCallIntended is durable before the tool starts executing.
2. **Result before use.** An LLM response or tool result is durably appended before it influences any later decision or effect.
3. **Blob before event.** A blob is durable before any event referencing it is appended.
4. **Pure reducer.** State is a function of the events only. No clock, randomness or IO in state.
5. **Single writer.** One process holds the run lock for the whole time it appends.
6. **Append-only.** Sequence numbers are contiguous from 1. Records are never rewritten.
7. **Tail repair only.** Truncation happens only at the tail of the last segment. Corruption elsewhere is fatal and never skipped.
8. **fsync failure is fatal** for the run. Never retry fsync.
9. **No blind retry.** An in-doubt call is retried only if its effect class allows it.
10. **Stable idempotency key** across all attempts of one logical call.

## 13. Testing strategy

The testing is the main selling point of this project. Budget at least as much effort for it as for the engine.

- **Reducer golden tests**: event fixtures in, expected state out.
- **Log fuzzing** (Go native fuzzing): random truncation and bit flips on valid logs. Seed the corpus with a multi-segment rotated log and a record right at the length cap boundary. The reader must return a valid prefix or a corruption error. It must never panic and never return a damaged record.
- **Failpoints**: tiny named hooks compiled in as no-ops. Planned points: before\_intent\_sync, after\_intent\_sync, after\_tool\_execute\_before\_result\_append, after\_result\_append\_before\_sync, mid\_record\_write (writes half a frame, then exits), during\_blob\_write, after\_blob\_write\_before\_event\_append (verifies orphaned blobs are harmless), after\_segment\_rotate\_before\_header\_sync (verifies incomplete trailing segment deletion), after\_llm\_response\_before\_append.
- **Crash matrix**: for every failpoint and every step of a scripted scenario, run the agent in a subprocess that exits hard at that point (`os.Exit(137)`), then resume. Assert that (a) the final result equals that of an uncrashed run, (b) Idempotent and Reconcilable effects appear exactly once in the ledger when recorded as succeeded, (c) an in-doubt AtMostOnce call ends in NeedsAttention and is never duplicated, (d) verify-log passes. **Scope note:** `os.Exit` keeps OS page-cache (unsynced) writes, so the crash matrix proves recovery from **process crashes**, **not power loss** — including for the `before_sync` failpoints (`before_intent_sync`, `after_result_append_before_sync`, `after_resolve_append_before_sync`).
- **Fault-injecting filesystem wrapper**: simulate short writes, ENOSPC and fsync errors.
- **Hygiene**: run all tests with the race detector, plus a goroutine leak check.
- **Benchmarks**: append throughput and p50 and p99 latency under each sync mode. Put the numbers in the README.

## 14. Build plan

**M0 Scaffolding.** Repo, go.mod, CI (go vet, staticcheck, go test -race), AGENTS.md, docs/adr. Done when CI is green on the empty skeleton.

**M1 Event log.** Framing, segment writer and reader, CRC, tail repair, sync modes, in-memory Log, verify-log. Done when the fuzz tests run five minutes clean and the torn-tail tests pass.

**M2 Events and reducer.** Event types, codec with schema\_version, blob store, Apply, decide. Done when golden tests pass and the import-ban test for the state package is in place.

**M3 Engine, happy path.** Run loop, scripted provider, calc and fs tools, budgets, CLI run and inspect. Done when an end-to-end scripted run completes and its log folds to the same state twice.

**M4 Recovery.** Run lock, intents, in-doubt handling by effect class, ledger\_append tool, failpoints, crash matrix. Done when the crash matrix is green and you can kill -9 a run mid-way and resume it.

**M5 Real model.** Anthropic adapter, retries, usage capture, YAML config, resume, ls and resolve commands. Done when a real task survives a manual kill and resume.

**M6 Replay, fork, diff.** Verify mode, --until, fork, diff with exit codes. Done when a fixture where only the prompt changed produces the correct first divergence.

**M7 Polish.** stats, benchmarks, README with the architecture diagram, and a 60-second demo: run, kill, resume, replay, fork, diff.

**M8 Rules.** Live and post-run tool-call rules (allow, block, require approval) with rule-decision events (rule ID, rule version, verdict, reason). Also see [ADR 0006](adr/0006-secret-redaction-before-write.md) for secret redaction required before M5 (real provider) or network/shell tools.

## 15. Working with agentic coding tools

**Workflow**

- One milestone per branch, one small task per session. Name the files and invariants involved in the prompt.
- Spec first, tests first: ask the agent for failing tests from this document, review the tests, then ask for the implementation.
- Review the ordering of append, fsync and execute in every change that touches engine or eventlog. That is where subtle bugs hide and where tools are most likely to take shortcuts.
- Record every non-obvious decision as a short ADR so later sessions do not relitigate it.
- Ask the agent to try to break its own code: write a failing crash scenario before you accept a recovery change.

**AGENTS.md draft**

```
# AGENTS.md
Project: agentwal, a crash-safe agent execution engine in Go.
Read docs/ARCHITECTURE.md before changing anything. The invariants in
section 12 are law.

Rules:
- Write the failing test first, then the implementation.
- Standard library first. Ask before adding a dependency.
- internal/state must not import time, math/rand, os, net or anything doing IO.
- Never swallow errors from write, fsync or close. fsync failure is fatal.
- A new event type needs: schema entry, reducer case, golden test,
  inspect rendering.
- Run go vet, staticcheck and go test -race ./... before declaring done.
- Keep diffs small. Do not refactor unrelated code.
- If a requirement is ambiguous, stop and ask instead of guessing.
```

**Example prompt for M1**

Implement internal/eventlog per section 4 of docs/ARCHITECTURE.md. Start with tests: round trip of N records, truncation at every byte offset of the last record, a bit flip in every byte, and a Go fuzz target for the reader. Then implement the Log interface with a file-backed and an in-memory version. Do not touch other packages. Report which invariants from section 12 your code relies on.

## 16. Stretch goals and risks

**Stretch goals**

- Parallel tool calls with a worker pool (the reducer is already order-independent).
- An MCP adapter so any MCP server can be registered as a tool.
- A sandboxed shell\_exec using Linux namespaces, cgroups and seccomp.
- Back the RunIndex with your own key-value store.
- Re-implement the record framing and tail-repair scan in Rattle and prove that repair always yields a valid prefix of the log.
- Distributed workers with lease-based run ownership.

**Risks**

- Scope creep toward distribution. Keep v1 single-process until the crash matrix is solid.
- Nondeterminism leaking into decide or Apply. The import ban and replay verification are the defences.
- fsync cost. Keep sync as a config knob and publish the benchmark numbers so the trade-off is visible.
- Tool authors mislabelling effect classes. Default to AtMostOnce for anything undeclared, and document each built-in tool’s class and why.
