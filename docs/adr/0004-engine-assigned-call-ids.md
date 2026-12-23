# 0004: Engine-assigned call IDs

## Status

Accepted

## Context

LLM providers assign their own tool-call IDs, which may not be unique across malformed responses or consistent across providers, and directly hashing them into idempotency keys couples recovery semantics to provider quirks.

## Decision

- The engine assigns each logical tool call its own `call_id` derived deterministically from `(step, position)`.
- The provider's call ID is stored separately for message reconstruction.
- The idempotency key is derived from `(run_id, engine_call_id)` and remains stable across all retries of the same logical call.

## Consequences

- Duplicate provider IDs cannot collide in `RunState` call maps.
- Forked runs derive new idempotency keys from the fork's `run_id`, preventing collisions with parent side effects.
