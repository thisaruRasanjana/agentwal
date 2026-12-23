# 0002: Atomic batch tool intents

## Status

Accepted

## Context

In `RunTools`, writing one `ToolCallIntended` record per tool call creates a crash window where tail repair truncates a torn batch mid-way, leaving only a subset of the step's calls intended before any execution begins.

## Decision

- Write all tool-call intents for a step as a single CRC-framed batch record (`ToolCallIntended`) and `fsync` once before executing any tool.
- Write retries as single-call intent records.
- As a defense-in-depth fallback if a future format ever splits intents, the reducer can derive the expected call set from `LLMResponded` and emit missing intents before execution.

## Consequences

- A crash mid-write either commits the entire step's intent batch or none of it; partial intent batches cannot occur in v1.
- `fork --at <seq>` cannot split a step's intent batch across the fork boundary.
- Large tool arguments stay in `blobstore`, keeping batch records well below the 16 MiB frame limit.
