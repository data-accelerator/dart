# ADR-0016: Read client subranges from published disk blocks

- Status: accepted
- Date: 2026-12-17
- Supersedes: none
- Binds: docs/store.md lease reads, docs/engine.md ordered Range prefetch

## Context

A small client range can touch a large block. Reading all of an already
validated disk block makes the cost of each hit proportional to the slot
payload even when the response needs only a few bytes.

## Decision

Allow the engine to request a block-relative half-open interval from a
published disk entry. Pin the selected slot through the copy and reject reads
past the published length. Count a borrowed hit once at pin time. Keep partial results
local to the client response. A miss continues through the existing whole-block
lookup and validation path, including shared loads and peer relay.

## Consequences

Only boundary blocks require clipping. Prefetch admission still budgets the
whole block because a cache miss may require it. A partial disk miss incurs an
extra lookup. Hybrid keeps its full-block promotion policy.

## Alternatives considered

Putting partial results into a block flight would let a peer or another
range receive incomplete bytes. An unpinned section reader could race reuse
of the same disk slot.
