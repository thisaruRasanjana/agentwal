# 0003: Effect classes and fail-closed recovery

## Status

Accepted

## Context

Exactly-once execution on arbitrary external systems is impossible after an arbitrary crash between tool execution and result durability. Blindly retrying in-doubt calls risks duplicate side effects.

## Decision

- Every tool declares one of four effect classes: `Pure`, `Idempotent`, `Reconcilable`, or `AtMostOnce`.
- Any tool without a declared class defaults to `AtMostOnce` (fail closed).
- If `Reconcile` returns an error for a `Reconcilable` tool, retry reconciliation with backoff and then enter `NeedsAttention`; never fall through to `Execute`.
- Mark results recovered via `Reconcile` with `reconciled: true` and exclude them from tool latency statistics.
- Operator resolution via `agentwal resolve` supports `--succeeded --result <text>` (passed to the model explicitly marked as operator-supplied), `--failed --error <msg>`, and `--retry [--note <text>]` (logs override, increments attempt, keeps same idempotency key).

## Consequences

- Recovery never blindly duplicates non-idempotent or unverified effects.
- Tool latency p50/p99 metrics reflect actual tool execution time, not reconciliation lookups.
