# ADR-0017: Share active whole-block disk copies

- Status: accepted
- Date: 2026-12-17
- Supersedes: none
- Binds: docs/store.md lease acquisition, docs/engine.md borrowed block delivery

## Context

Multiple readers can hit the same published disk block before any one of
them finishes copying it. Sharing that work must respect deletion, eviction,
independent cancellation and the mutable Get interface.

## Decision

Join only concurrent whole-block lease copies of the same indexed slot.
Pass the caller context through engine cache lookups. A canceled waiter can
leave without stopping the leader or other consumers. The leader owns its
synchronous file read through completion. Detach the group on completion
and retain a result reference only for waiters still present.

## Consequences

A successful consumer owns an independent lease. A failed copy wakes all
remaining waiters with the error. Removing the index prevents a later
publication from joining an old group. Mutable copies, partial client
ranges and hot-set promotion paths remain separate.

## Alternatives considered

A flight keyed by block alone could serve an old copy after removal and
reinsertion. A shared condition without cancellation could delay unrelated
request cleanup behind another request's slow read.
