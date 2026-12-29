# 0006: Secret redaction before persistence

## Status

Accepted (must be implemented before any real LLM provider or network/shell tool)

## Context

`agentwal` persists full LLM requests/responses and tool inputs/outputs to the append-only WAL and content-addressed blob store. Once real providers (M5), `http_get`, or `shell_exec` are wired in, API keys, bearer tokens, credentials, and environment secrets could accidentally enter prompts, headers, or tool outputs. Because the WAL is immutable and append-only, leaking a secret into a recorded event or blob cannot be safely scrubbed in place without breaking log integrity and hashes.

## Decision

- Redact secrets **before** anything is written to the blob store or appended to the WAL (including `LLMRequested`, `LLMResponded`, `LLMFailed`, `ToolCallIntended`, `ToolCallFinished`, and error strings).
- Store only the redacted payloads in blobs and events; compute `request_hash` over the canonical redacted request so replay stays deterministic and self-consistent.
- Keep redaction rules declarative/plug-in friendly (defaulting to known secret env values plus standard credential patterns) so callers can extend them without changing the WAL format.
- Defer implementation until immediately before the first real provider (M5) or network/shell tool (`http_get`, `shell_exec`), since M0–M4 only run with local scripted providers and confined fixture tools.

## Consequences

- Append-only logs and blobs stay safe to inspect, share, and diff once real credentials are in use.
- Replay hashes match the exact redacted payloads that were persisted.
- Redaction cannot be bypassed by writing raw secrets to the blob store first.
