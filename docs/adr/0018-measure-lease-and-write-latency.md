# ADR-0018: Measure lease lookup and client write latency separately

- Status: accepted
- Date: 2026-12-17
- Supersedes: none
- Binds: docs/store.md lease sources, docs/engine.md metrics, docs/observability.md engine histograms

## Context

A local cache hit can involve a RAM pin, a disk read or a disk promotion.
Response time also depends on the client accepting bytes. Existing fetch
durations and cache hit totals cannot distinguish these costs.

## Decision

Attribute each successful engine lease lookup to the tier supplying its
bytes. Store reports the source with the lease. A promotion reports disk,
subsequent RAM hits report RAM and an unknown source emits no observation.
Observe each client block Write separately, including partial or failed calls.

## Consequences

Cardinality stays fixed across keys, peers and URLs. Prefetch and peer
serving can produce samples without a corresponding client write. Shared
loads can serve several consumers from a single lookup. Aggregate histogram
quantiles cannot be added to reconstruct an individual request.

## Alternatives considered

Inferring the source from configured cache mode would conflate both tiers
in Hybrid. Checking membership after the fact races eviction and promotion.
