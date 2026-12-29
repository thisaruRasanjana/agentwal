# Verification: replay, comparison and rules

This adds to [docs/ARCHITECTURE.md](ARCHITECTURE.md). Where they conflict, raise it.

## Logged data requirements
- **Segment header** (kept there rather than repeated on every JSON envelope):
  `run_id` and segment `format_version` (with its own CRC32C).
- **Each event envelope:** `seq`, `ts`, `type`, per-event `schema_version`, and `payload`.
- **Model calls:** requested model name, provider-returned model ID *(to add before freezing log v1)*, parameters, full prompt (`request_ref`), full response.
- **Tool calls:** tool name, `tool_version` *(to add before freezing log v1)*, inputs, output or error, idempotency key, and `EffectClass` (`pure`, `idempotent`, `reconcilable`, `at_most_once` — no separate boolean).
- **Rule decisions (M8):** rule ID, rule version, verdict (`allow`, `block`, `require_approval`), reason.

Secrets must be redacted before anything is written (see [ADR 0006](adr/0006-secret-redaction-before-write.md)). Redaction must be implemented before adding any real LLM provider (M5) or network/shell tool.

## Replay modes
- **Verify mode (base, ARCHITECTURE.md §8):** re-fold and recompute `request_hash` for every `LLMRequested`, reporting mismatches with zero live effects. `--until N` inspects state as of `seq N`.
- **Exact replay:** return recorded outputs. No model or tool is executed.
- **Changed replay:** call the new model or prompt. Return a recorded tool result only when the call matches (on **canonical JSON** arguments via `events.CanonicalizeJSON`). On an unmatched call, stop and report it.

## Comparison
Base diff follows ARCHITECTURE.md §8: align by logical step and call order, compare request/response/tool-args/result hashes and retry-count deltas, report the first divergence plus totals, and exit non-zero when runs diverge.

A later classification layer on top of hash diff classifies the comparison as:
- **Broken:** a requirement about the run is violated.
- **Changed:** actions differ but all requirements hold.
- **Same:** actions match (wording may differ).

## Rules (M8)
The runtime checks each tool call before executing it. The same requirement should be usable as a live rule and as a test over a recorded run. Rule-decision event schemas are deferred until M8.

## Resolved decisions
- **Tool-call argument matching:** canonical JSON (`events.CanonicalizeJSON`).
- **Parallel tool-call ordering:** one atomic batch intent record in emission `Position` order; completion events may arrive in any order; reducer flushes tool result messages in `Position` order (ADR 0002).
- **Large payload storage:** payloads above ~4 KiB are stored in content-addressed `blobs/<aa>/<sha256>` with SHA-256 verification on every read and during `verify-log`.
