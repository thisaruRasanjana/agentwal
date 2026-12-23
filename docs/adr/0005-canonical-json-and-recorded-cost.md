# 0005: Canonical JSON hashing and recorded cost

## Status

Accepted

## Context

Determinism checks compare recomputed `request_hash` values across replays, and `max_cost` budgets are enforced inside `decide(state)`. Go's default `encoding/json` escapes HTML characters and can alter float representations, and external price-table edits would change historical cost calculations.

## Decision

- Compute `request_hash` as SHA-256 over RFC 8785-style canonical JSON: sorted keys, no insignificant whitespace, HTML escaping disabled, decoded with `UseNumber`, and avoiding floats in hashed structures where possible (e.g., fixed-point temperature).
- Compute and record cost on `LLMResponded` at call time so `decide` and `stats` read recorded cost rather than depending on a mutable price table.
- Keep `schema_version` per event type and independent of the segment format version.

## Consequences

- Replay checks stay stable even when the price table or unrelated event schemas change.
- Cost budgets inside `decide` remain strictly deterministic.
