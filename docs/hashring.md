# `internal/hashring`

Weighted Rendezvous Hashing (HRW) for placement, plus a breadth-first
tree with separate root/descendant degrees for distribution. These are DART's two
**deterministic, coordination-free** primitives.

- Source: `internal/hashring/hashring.go`, `internal/hashring/tree.go`
- Tests: `internal/hashring/hashring_test.go`, `internal/hashring/tree_test.go`
- Import path: `github.com/data-accelerator/dart/internal/hashring`

## 1. Overview

The system has no central coordinator, so every node must independently derive
an **identical** result from the same `(key, member-set, weights)` inputs:

- **Placement** — which node owns a chunk (plus replica candidates): weighted HRW.
- **Distribution topology** — when many nodes read the same chunk, who relays to
  whom: interpret the supplied total order as a breadth-first tree using common
  root/descendant degrees (ADR-0019).

This package provides only pure computation. Membership source, epoch handling,
and reader-set maintenance belong to higher layers (`internal/cluster`, etc.).

## 2. Concepts

| Term | Meaning |
|---|---|
| `key` | The 64-bit key fed into the hash (e.g. a chunkKey). |
| `Node` | A cluster member with a stable `ID` and a capacity `Weight`. |
| Placement order `L` | The return of `Rank(key, nodes)`: a total order by descending HRW score. `L[0]` = owner, `L[0..R-1]` = replica candidates. |
| Breadth-first tree | An ordered node sequence (the placement order, or the active-reader-set order) interpreted as a breadth-first tree; navigation operates on **index positions**, with either a uniform degree or an independent root degree. |

> Placement HRW runs over **root-eligible Ready nodes** (ADR-0009). The engine
> anchors the tree at the preferred owner and appends HRW-ranked eligible active
> readers, excluding a duplicate owner. This package ranks the supplied nodes
> and computes tree structure over the supplied sequence; it does not discover
> roles or choose membership scope.

## 3. Public API

### 3.1 `type Node`

```go
type Node struct {
    ID     string  // stable identity: identical cluster-wide, stable across restarts; never derive from ephemeral values like PodIP
    Weight float64 // relative cache capacity; <=0 is treated as 1; equal weights reduce to standard HRW
}
```

- `ID` must be byte-identical across all nodes (same encoding/case, no stray
  whitespace); otherwise the hashes differ and the ring splits.
- `Weight` determines ownership share, proportionally (see §4).

### 3.2 `func Hash64(key uint64, nodeID string) uint64`

Deterministic 64-bit hash: FNV-1a (over the little-endian 8 bytes of `key`
followed by the raw bytes of `nodeID`) then an fmix64 finalizer.

- **Complexity**: O(len(nodeID)).
- **Determinism**: fully specified; identical across platforms and Go versions;
  pinned by cross-language golden tests.
- **Stability**: changing this function reshuffles the entire ring — a
  **breaking change** that must bump the epoch (see §6).

### 3.3 `func Rank(key uint64, nodes []Node) []Node`

Returns a **new slice** of `nodes` ordered by **descending** HRW score for `key`.

- Score: `score = Weight / -ln(u)`, with `u = (Hash64(key,ID)+0.5)/2^64 ∈ (0,1)`.
  Higher score ranks first.
- **Tie-break**: equal scores order by ascending `ID`. Since IDs are unique this
  is a strict total order, so **the result is independent of input order** — the
  foundation of the coordination-free design.
- **Does not mutate** the input; returns a freshly allocated slice owned by the
  caller.
- **Complexity**: O(m·L) hashing + O(m log m) sort (m = node count, L = mean ID
  length).
- **Boundary**: nil/empty `nodes` returns an empty slice.

```go
r := hashring.Rank(chunkKey, members)
owner := r[0]        // authoritative holder
replicas := r[1:R]   // replica candidates
```

`InTop(key uint64, nodes []Node, id string, n int) bool` answers a membership
query over the first `n` ranks in O(len(nodes)) time and O(1) extra space.
It uses the same score and ID ordering, returning false for absent IDs or
non-positive counts.

### 3.4 `func Top(key uint64, nodes []Node, n int) []Node`

Returns the top-`n` nodes (owner + replica candidates).

- `n <= 0` → nil; `n >= len(nodes)` → all.
- Semantically equivalent to `Rank(...)[:n]`.
- **Complexity**: currently a full `Rank` then a slice, O(m log m). (Can be
  optimized to O(m log n) with partial selection, see §8.)

### 3.5 Breadth-first tree: `Parent` / `Children` / `Depth`

These operate on **index positions** in `[0, n)`, where `n` is the sequence
length and `k` is the fanout (max children per node, ≥1). The sequence itself
(which index is which node) is obtained by the caller via `Rank`.

```go
func Parent(i, n, k int) int     // parent index of i; root (i==0) returns -1
func Children(i, n, k int) []int // direct children indices of i (ascending); leaf returns nil
func Depth(i, n, k int) int      // number of edges from root to i (root = 0)

func ParentWithRootFanout(i, n, k, rootK int) int
func ChildrenWithRootFanout(i, n, k, rootK int) []int
func DepthWithRootFanout(i, n, k, rootK int) int
```

The uniform helpers use rootK=k. The engine supplies rootK=1 and k=2 by
default. Both degrees must be positive (ADR-0019).

- Position 0 is the preferred owner. Fill each parent's children in rank
  order before advancing to the next parent. The owner receives positions
  1 through rootK as children, clipped to the sequence length.
- For a valid position `i > rootK`, the parent is
  `1 + (i - rootK - 1) / k` using integer division. Reader parent `p`
  receives up to k consecutive children starting at `1 + rootK + (p-1)*k`.
  Check that p is at most the last node's parent before multiplying.
- Parent lookup takes O(1) time. Depth follows parents in O(depth) time
  for k>1 and uses direct arithmetic for k=1. Neither allocates.
  Enumerating children takes O(1 + child count) time and allocates only
  for children present, even with large configured degrees.
- Invalid positions or degrees return -1 for parent and depth and nil for
  children. The root has parent -1 and depth zero. Leaves return nil.
- **Degenerate cases**: rootK=k=1 gives a linked list (`Parent(i)=i-1`);
  rootK≥n-1 gives a star. With rootK>1 and k=1, each root child heads a chain.

```go
// L is the owner followed by eligible readers in HRW order.
// After finding this node's index i in L (i > 0):
parentIdx := hashring.ParentWithRootFanout(i, len(L), fanout, rootFanout)
parent := L[parentIdx] // pull / relay from it
```

## 4. Invariants & Guarantees

Callers may rely on the following (each is guarded by a test, see §7):

1. **Determinism**: identical `(key, node-set, weights)` → identical `Rank`
   output, independent of input order, platform, or build.
2. **Total order**: `Rank` is a strict total order (score desc + ID asc
   tie-break), no ambiguity from ties.
   Fixed per-member weights preserve the relative order of common nodes under
   set additions/removals. The engine's owner-rooted tree locally inserts eligible
   self before ranking readers (ADR-0010); normal ancestors must precede self.
   Changing weights can change relative order and requires the epoch boundary.
3. **Weight proportionality**: the probability a node becomes owner equals
   `weight_i / Σweight` (weighted HRW / straw2).
4. **Minimal disruption**: adding/removing one node reassigns only ~`1/(m±1)` of
   keys; on addition, keys move only onto the new node, never between two
   pre-existing nodes.
5. **Breadth-first tree structure**:
   - any prefix `[0..m]` forms, under the parent pointer, a **connected subtree
     containing the root** (the "joined-so-far" set is always a valid tree);
   - every non-root node's parent **ranks earlier** (the parent entered the
     sequence earlier and is more likely to already hold the data);
   - `Children` over all nodes is exactly a **partition** of `[1, n)` (each
     non-root position has exactly one parent);
   - acyclic — following `Parent` from any node always reaches the root;
   - the root has at most rootK children and descendants at most k
     (the uniform API has rootK=k).

## 5. Concurrency & Call Permissions

- **All functions are pure with no package-level mutable state**, hence
  inherently **goroutine-safe**; call concurrently without locking. (`-race`
  passes.)
- `Rank`/`Top` **do not mutate** the input `nodes`; they return a **freshly
  allocated** slice the caller owns exclusively and may modify freely.
- `Node` is a value type, copied by value; slice elements are value copies, so
  the returned slice's elements do not alias the input's.
- No I/O, no global initialization, no `init()`, no external dependencies (only
  stdlib `encoding/binary`, `math`, `sort`).
- **Caller contract**:
  - the placement layer calls `Rank`/`Top` with **root-eligible Ready nodes**;
  - the engine appends ranked eligible active readers after the preferred owner,
    deduplicates that owner and calls the WithRootFanout navigation APIs on
    this sequence's **indices**. Tracking disabled uses all eligible Ready readers; a missing
    tracked snapshot routes directly to the owner;
  - `Parent`/`Children`'s `n` must equal the length of the sequence in use, and
    `i` must be a valid index within it, otherwise you get -1/nil.

## 6. Determinism / Stability Contract

- ADR-0019 uses standard breadth-first order for both uniform and asymmetric
  degrees. This changes parent positions relative to preorder. Appending
  to an unchanged prefix preserves its edges for fixed degrees. Reordering
  readers or inserting into the prefix can change them. Every ordinary
  parent still precedes its child, so the layout requires no flight isolation
  or epoch change. Hash64, HRW ranking, placement, chunk keys and peer wire
  fields stay unchanged.
- Asymmetric golden trees come from `contrib/golden/root_fanout_reference.py`,
  an independent materialized-tree implementation. CI cross-checks the committed
  fixture when `DART_GOLDEN_REF=1`.

<!-- CANONICAL id="hash64-wire" -->
- The construction of `Hash64` (FNV-1a byte order + fmix64 constants) and the
  `score` formula are **part of the protocol**. Any change reshuffles the ring /
  changes tree shapes — a **breaking change**: it must bump the cluster epoch and
  rely on epoch convergence under the read-only semantics (while old and new
  views coexist, only routing efficiency is affected, never correctness).
<!-- /CANONICAL id="hash64-wire" -->
- **Floating point note**: `score` uses `math.Log` — assembly on amd64/s390x,
  portable Go elsewhere; the implementations are bit-identical across platforms
  today (verified: 0 bit-differences over 50M samples, and 0 weighted-order
  divergences in a 1000-case Python-vs-Go cross-check). The pinned tests compare
  *orders*, never raw floats, so a future 1-ulp toolchain drift would only
  surface at an exact tie. `u=(h+0.5)/2^64` stays inside `(0,1)` — except the
  top 1024 uint64 hash values, where float64 rounding yields `u=1.0` exactly
  (score `-Inf`, probability ≈ 5.5e-17 per key-node pair; benign: `-Inf` sorts
  last and ties still break by ID, so the total order and input-order
  independence hold). For equal weights the HRW order is
  equivalent to descending `Hash64` integer order — cross-validation confirmed
  the float order == the integer order, and the measured minimum hash gap
  (~5.5e16) far exceeds the float-ambiguity threshold (~2^11), so floating point
  introduces no ordering ambiguity. (`Weight` values that are NaN or non-finite
  cannot arrive: weights are JSON-carried or hardcoded — see A4 of
  docs/design-assumptions.md.)
- **Golden value source**: the golden values (`Hash64`, weighted and
  equal-weight `Rank` orders — plus `ChunkKey` and epoch in their packages) are
  computed by an **independent Python implementation**,
  `contrib/golden/golden_reference.py`, tracked in this repo. CI runs it and
  diffs every record against the live Go code (`DART_GOLDEN_REF=1 go test`),
  so the "independent implementation" claim is executable and regenerating
  goldens has a canonical source. Changing the hash trips the golden test
  immediately.

## 7. Testing

- **Results**: `go vet` clean; `go test` all pass; `go test -race` all pass.
- **Coverage** reached 100% of statements with the breadth-first tree tests.
- **Reproduce**:

```bash
# In the sandbox, export the cache dirs first (see docs/README.md)
go test ./internal/hashring/ -v -count=1
go test ./internal/hashring/ -race -count=1
go test ./internal/hashring/ -cover -count=1
```

### Test list (property each guards)

| Test | Property guarded |
|---|---|
| `TestHash64Golden` | `Hash64` matches the 5 golden values from an independent Python reference (cross-implementation determinism) |
| `TestRankGolden` | full ordering for a fixed node-set+key matches the golden order (float order == integer order) |
| `TestRankWeightedGolden` | weighted w / -ln(u) ordering pinned against the Python reference |
| `TestHash64AgainstPythonReference` | CI (DART_GOLDEN_REF=1) diffs every golden record against the tracked Python script |
| `TestParentZeroAllocs` / `TestDepthZeroAllocs` | tree navigation allocates nothing (arithmetic parent lookup) |
| `TestBreadthFirstPrefix` | parents never decrease by rank and appending readers preserves every existing edge |
| `TestBreadthFirstLargeIndices` | near-limit child arithmetic and chain depth with multiple root children |
| `TestRankShuffleInvariant` | 200 random input shuffles yield byte-identical `Rank` output (core coordination-free property) |
| `TestRankDoesNotMutateInput` | `Rank` does not mutate the caller's slice |
| `TestRankIsPermutation` | output is a permutation of the input, no dupes/omissions |
| `TestTieBreakStableAcrossShuffle` | the tie-break forms a total order (stable under shuffles) |
| `TestUnweightedBalance` | equal weights spread ownership evenly (10 nodes, rel dev ≤10%) |
| `TestWeightedDistribution` | ownership share ∝ weight (1:1:2:4, rel dev ≤8%) |
| `TestMinimalDisruption` | adding 1 node migrates only ~1/(m+1) of keys, and only onto the new node |
| `TestTopAndEdgeCases` | `Top` boundaries (n≤0/oversize), `Rank(nil)`, zero-weight==1 |
| `TestRootFanoutGolden` | independent Python parent/children/depth goldens for asymmetric, uniform, singleton, chain, uneven and wide-root trees |
| `TestRootFanoutProperties` | parent/children inverses, strict earlier edges, degree/depth bounds and equal-degree compatibility across 128 sizes |
| `TestRootFanoutBoundsAndAllocations` | invalid inputs, huge degrees bounded by node count, allocation-free parent/depth navigation |
| `TestTreeGolden` | Python reference tree shape for n=7,k=2 (Parent/Children/Depth) |
| `TestChainWhenK1` | k=1 degenerates to a linked list |
| `TestParentChildrenInverse` | Parent/Children are inverses over a broad (n,k) matrix |
| `TestFanoutDegree` | each node has ≤ k children |
| `TestNoCyclesReachRoot` | following Parent always reaches the root, no cycles |
| `TestPartitionExactlyOnce` | Children partitions `[1,n)` exactly |
| `TestPrefixConnectivity` | any prefix is a connected subtree containing the root |
| `TestTreeEdgeCases` | out-of-range / single-node / k<1 return contract |

## 8. Limitations & TODO

- **Hash**: currently FNV-1a+fmix64 (dependency-free, adequate distribution). The
  design target is xxh3/highwayhash; if switched, follow the §6 breaking-change
  process and update the golden values.
- **`Top` performance**: currently a full sort then slice; for large member sets
  it can become a heap-based partial selection (O(m log n)).
- **`Rank` caching**: rankings for hot keys could use a small LRU cache
  (invalidated on membership epoch change); not built in here — left to the
  caller.
- **Real-holder awareness**: the deterministic breadth-first tree is the
  coordination-free fallback; at runtime, real holder information can be used to
  skip intermediate nodes that are "in the tree but hold no data" (implemented in
  the distribution layer, not here).
