# ADR-0019: Assign distribution parents in breadth-first order

- Status: accepted
- Date: 2026-12-25
- Supersedes: ADR-0011
- Binds: docs/design-assumptions.md A3, docs/hashring.md tree navigation and Stability Contract, docs/engine.md routing and Stability Contract, docs/node.md assembly, docs/dart.md configuration

## Context

[Issue #148](https://github.com/data-accelerator/dart/issues/148) calls for
earlier-ranked readers to fill the relay positions first. Balanced preorder
partitions can put a late reader above an earlier leaf. Appending a reader
can move existing edges, and each parent lookup descends through the partitions.

## Decision

Keep the preferred owner first and eligible readers in their existing HRW
order, then assign consecutive children to each parent in order, filling
the owner's degree (default one) and each reader's degree (default two)
before moving to the next parent.

## Consequences

Both degrees remain positive cluster-wide settings. Equal degrees give a
uniform breadth-first tree. The root degree applies to position zero alone.
Root-only nodes remain excluded from the reader list. The degree bounds
normal children in one shared tree. Hedges, fallback and different reader
snapshots can still produce extra transfers.

Parent lookup takes constant time and depends only on position and degrees.
Appending at the end leaves existing edges intact. Insertion or removal
inside the ranking can shift positions. Earlier readers do more forwarding
and an incomplete last level can leave unequal subtrees.

Ordinary dependencies still point to earlier readers under the common order.
Owner requests remain terminal. Placement, weights, block keys, ordering
epoch, flight sharing and wire framing stay unchanged. No epoch bump is
needed. Deploy the same layout and degrees throughout the cluster to obtain
a common tree. Old and new layouts can choose different parents even with
identical membership and degrees.

## Alternatives considered

Balanced preorder spreads descendants evenly but recomputes partitions as
the set grows. Round-robin assignment within each level also balances
subtrees, but can give a later reader work before an earlier reader has
filled its degree. Standard breadth-first order keeps relays in a prefix
of the ranking and makes navigation independent of the total reader count.
