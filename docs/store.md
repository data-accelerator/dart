# `internal/store`

DART's block cache: fixed-size blocks keyed by `BlockKey`, backed by
managed RAM arenas or preallocated disk arenas.

- Source: `internal/store/store.go`
- Tests: `internal/store/store_test.go`
- Import path: `github.com/data-accelerator/dart/internal/store`

## 1. Overview

Blocks (default 4 MiB, from `internal/chunk`) are the physical cache unit. The
**disk tier** is one preallocated file per budget split into equal-size slots,
with an in-memory index, an LRU eviction list, and a free list. Because blocks
are fixed-size and read-only, eviction is just "free a slot" — **O(1), zero
fragmentation, no compaction**.

On top of that there are two more layers, both implemented:

- the **owned/borrowed two-budget split with TinyLFU admission** (§3.4);
- an optional **in-memory hot set** plus the **hybrid** store that puts it in
  front of disk (§3.5).

Every tier is only a cache: DART is read-only, so the source of truth is always
the remote origin (registry, OSS bucket, package repo). Evicting from memory or
from disk can never lose data — it only costs a re-fetch. The tiers differ in
what they save: memory removes a disk read, disk removes an origin fetch.

## 2. Concepts

| Term | Meaning |
|---|---|
| `BlockKey` | `{Chunk uint64, Block uint64}` — the chunk and the block index within the object. |
| slot | A fixed-size region of the backing file; holds exactly one block's bytes. |
| capacity | `Slots` — the number of blocks the store can hold before evicting. |

## 3. Public API

### 3.1 `type BlockKey`

```go
type BlockKey struct { Chunk uint64; Block uint64 }
```

### 3.2 `type Store`

```go
type Store interface {
    Get(k BlockKey) (data []byte, ok bool, err error)
    GetReader(k BlockKey) (r io.Reader, n int64, ok bool, err error)
    Put(k BlockKey, data []byte) error
    Has(k BlockKey) bool
    Delete(k BlockKey) bool
    Len() int
    Close() error
}
```

`Get` returns a **copy** of the block bytes; the caller owns it and may modify
it freely. `GetReader` returns an `io.SectionReader` over the block's slot plus
its length, so a block can be **streamed out without a copy**. It refreshes LRU
recency like `Get`; a slot-backed reader requires its caller to prevent slot
reuse throughout consumption (§5). The shipped peer path holds an immutable
lease through delivery. Its compatibility adapter uses an independent `Get` copy.
Store methods are safe for concurrent use; a returned slot-backed reader has
this additional lifetime precondition.

### 3.3 `type DiskStore` and `func Open(Options) (*DiskStore, error)`

```go
type Options struct {
    Path     string // backing file, created and truncated to SlotSize*Slots
    SlotSize int64  // fixed bytes per slot = max block size
    Slots    int    // number of slots = capacity in blocks
}
func Open(opt Options) (*DiskStore, error)
```

Semantics:

- `Open` validates `Options` (`ErrBadOptions` if `SlotSize<=0` or `Slots<=0`),
  creates/truncates the file, and returns an **empty** store. The directory of
  `Path` must exist and be writable.
- `Put(k, data)`:
  - `ErrEmptyBlock` if `len(data)==0`; `ErrBlockTooLarge` if `len(data) >
    SlotSize`.
  - If `k` is already present, refreshes recency and returns without rewriting
    (blocks are content-addressed/immutable — same key ⇒ same bytes).
  - Otherwise takes a free slot, or **evicts the least-recently-used** block if
    at capacity, then writes and indexes the block.
- `Get(k)` refreshes recency on a hit and uses `ReadAt` to return a fresh
  copy. A miss returns `(nil, false, nil)`.
- `Has` preserves LRU order. `Delete` hides the block and defers reuse until
  active copies finish. A leased copy remains valid through final release
  even after slot reuse or Close. Callers of `GetReader` must protect the slot
  externally (§5). `Len` counts cached blocks. `Close` is idempotent.

```go
s, _ := store.Open(store.Options{Path: p, SlotSize: 4 * chunk.MiB, Slots: 4096})
defer s.Close()
_ = s.Put(store.BlockKey{Chunk: ck, Block: bi}, blockBytes)
b, ok, _ := s.Get(store.BlockKey{Chunk: ck, Block: bi})
```

### 3.3.1 Directory lock: `func LockDir(dir string) (*DirLock, error)`

An `flock`-style guard so two nodes never share one cache directory (see §5.1).
The returned `DirLock` is released by `Close`; on non-Unix platforms it is a
no-op stub.

### 3.4 Two budgets: `Tiered` (owned / borrowed) with TinyLFU admission

```go
type Class uint8            // Owned | Borrowed; String() prints "owned"/"borrowed" for logs/metrics
type ClassStore interface {
    Store
    PutClass(k BlockKey, data []byte, c Class) (admitted bool, err error)
    Stats() TieredStats
}
func OpenTiered(TieredOptions) (*Tiered, error) // {Path, SlotSize, Slots, OwnedFraction, OwnedFractionSet, Memory}
var ErrBadTieredOptions error  // invalid capacity/share, or fewer than two slots for a split budget
func (t *Tiered) ClassEnabled(c Class) bool
func (h *Hybrid) ClassEnabled(c Class) bool
func (t *Tiered) Touch(k BlockKey) // record an access in the estimator without reading (used by Hybrid)
```

`OwnedFraction` accepts finite values in `[0,1]`. The API zero value defaults to
0.8 unless `OwnedFractionSet=true`; explicit zero disables owned storage, while
one disables borrowed storage. `Slots >= 1` is required for a single class;
intermediate fractions require `Slots >= 2` and retain at least one slot in each
class. This extends ADR-0007's mandatory split under ADR-0009.

`ClassEnabled` reports the fixed class capacity in O(1) time/space and is safe
concurrently. A disabled class allocates no file, arena slots or borrowed sketch.
Its validated `PutClass` returns `(false, nil)` and `Reserve` returns `ErrNoSlot`
without waiting. Reads still search both classes: placement changes do not make
an existing immutable hit invalid. Disabled writes never evict the enabled class
or spill into Hybrid's RAM hot set. Hybrid delegates `ClassEnabled` when its back
store exposes it; other backends preserve their existing hot-set policy.

`Tiered` uses independent budgets. `TieredOptions.Memory=false` opens a
`DiskStore` file for each enabled class. With `Memory=true`, it opens a `MemStore`
for each enabled class and
ignores `Path`, creating no files or locks. Both share the class split and
TinyLFU policy (ADR-0007); RAM admission compares and evicts under the same
backend lock. Memory capacity is allocated lazily in arena segments, with compatible copied
reads and immutable existing keys as in §3.5. Closing/reopening starts empty.
The same capacity and fraction validation applies to both backends.
Memory-only `Stats().MemBlocks/MemSlots` sum both budgets; in a Hybrid those
fields describe its front hot set. Capacity bounds slots, excluding metadata,
caller copies and engine in-flight buffers.

| Budget | Content | Default share | Admission |
|---|---|---|---|
| `Owned` | blocks this node authoritatively holds (HRW top-Replicas) | 80% (`OwnedFraction`) | unconditional |
| `Borrowed` | copies fetched for a local read or relayed for a peer | 20% | TinyLFU |

**Why the split is the point:** without it a burst of hot borrowed copies would
evict the owned shard set, destroying the cluster's balanced distributed cache —
the aggregate capacity placement depends on. Independent backing stores mean
borrowed churn can only ever consume its own share.

**Admission:** once the borrowed budget is full, a candidate is stored only if
TinyLFU estimates it at least as popular as the block that would be evicted, so a
stream of one-shot relayed blocks cannot wipe warm entries. A rejection is
reported as `admitted=false`, **not** an error. The estimator counts exactly the
traffic admission governs: **borrowed hits, misses, and insertions** — owned hits
are excluded because owned blocks are never evicted via the sketch, and counting
them would fire the halving cadence (sized for the borrowed budget) far too
often, decaying warm borrowed estimates to zero where a one-shot could evict
them. A `Hybrid` mem-tier hit still feeds the backing estimator via `Touch`, so
a hot key's estimate does not decay while mem serves its reads; `Touch` is
class-aware. Disk membership checks take only the index lock, which is released
before slot reads or writes. The estimator still skips owned keys (owned blocks are mirrored into mem too, so a
class-blind touch would feed owned traffic right back in). The TinyLFU
comparison and victim removal run inside the borrowed store's own lock
(`putIfAdmitted`), so the victim compared is exactly the victim evicted — no
concurrent Get/Delete/Put can reorder the LRU in between. `Put` (the plain
`Store` method) defaults to `Borrowed`.

**Class migration:** a block lives in exactly one budget. Disabled-class writes
are declined before migration; existing copies remain readable. For enabled classes, `PutClass(k, Owned)`
drops any borrowed copy (promotion); `PutClass(k, Borrowed)` on an owned key
keeps the owned copy and refreshes its recency (never shadows it). Re-putting an
existing key refreshes recency in whichever budget holds it. Concurrent disk
writes and deletions for a key are serialized across both budgets.

The estimator (`sketch.go`) is a 4-bit count-min sketch plus a doorkeeper bloom
filter with periodic halving, so it tracks *recent* popularity and the long tail
of single-touch keys never looks popular. Its size is floored
(`minSketchKeys`): sizing it purely by cache capacity would give a tiny budget
only a handful of counters, every key would alias, and an unseen candidate would
inherit a warm entry's frequency — defeating admission.

```go
ts, _ := store.OpenTiered(store.TieredOptions{Path: p, SlotSize: 4*chunk.MiB, Slots: 4096})
admitted, err := ts.PutClass(key, data, store.Owned)
st := ts.Stats() // OwnedBlocks/Slots, BorrowedBlocks/Slots, AdmitRejected
```

The engine classifies automatically: a block is `Owned` when this node is in the
HRW top-`Replicas` for its chunk over root-eligible Ready members, else `Borrowed` (see
docs/engine.md).

### 3.5 Memory tier and `Hybrid`

```go
func OpenMem(MemOptions) (*MemStore, error)      // {SlotSize, Slots}
var ErrBadMemOptions error                       // SlotSize <= 0 or Slots <= 0
func (m *MemStore) Slots() int                   // capacity in blocks
func (d *DiskStore) Slots() int                  // capacity in blocks
func NewHybrid(mem *MemStore, back ClassStore) *Hybrid
```

`MemStore` manages fixed slots in lazy arena segments of at most 64 MiB (one
slot when larger). Slot and chunk descriptors, two bounded open-addressed indices,
free lists and intrusive LRU links allocate once at `OpenMem`. A chunk key maps to
a reusable local descriptor; descriptor plus block index maps to a payload slot.
Indices use backward-shift deletion, so steady churn does not accumulate tombstones
or allocate new entries. Lookup is expected O(1), worst-case O(slots).

`Acquire` pins immutable bytes without copying. `Get`/`GetReader` remain compatible
owned-copy APIs; copying happens outside the metadata lock. `Reserve` fills a
private slot, and `Reservation.Commit` publishes only after caller validation.
The arena and cache metadata perform zero steady-state allocations after the
needed payload segments exist; this does not claim zero allocations in HTTP,
request scheduling, flights, compatibility copies or pressure fallback (ADR-0010).

`Hybrid` is a `ClassStore` that puts a `MemStore` hot set in front of a backing
`ClassStore` (normally a `Tiered`):

- **write-through** — `PutClass` writes to the backing store and mirrors into
  memory. `admitted` is true if the block ended up cached anywhere: the backing
  store may decline a borrowed block by admission while memory still keeps it,
  which is a legitimate outcome, not a failure.
- **read promotion** — `Get` prefers memory and promotes a backing hit into
  memory, so a repeatedly-read block ends up served from RAM.
  With a disk Tiered backing store, `Acquire` pins a confirmed hit before
  reserving a private memory slot. The disk copy goes straight into that slot.
  One fill per key coordinates Get, Acquire and PutClass. Disk hits recheck
  RAM before pinning, and a clean backing miss retries RAM without another
  admission event. Overlapping readers
  can take independent disk copies. A successful promotion publishes the
  slot and returns a lease. Slow consumers can pin
  this hot entry. If reservation fails, Acquire can use a temporary disk lease.
  Get reads directly into a private buffer on this fallback. A disk miss leaves the hot set alone. A read failure aborts
  the reservation but can cost an evicted RAM victim. Deletion invalidates
  the backing entry before removing its RAM mirror. If that entry disappears
  during the copy, the reader receives a private lease without publishing it.
  Close drains backing reads before closing RAM. See
  `TestHybridDirectPromotion` and `TestHybridPromotionReadFailure`.
- **`GetReader` does not promote** — the streaming path is typically a one-shot
  relay, and promoting would mean buffering the whole block, defeating streaming.
- capacity accounting and the owned/borrowed budgets stay with the backing store;
  `Stats()` adds `MemBlocks`/`MemSlots`.

```go
mem, _ := store.OpenMem(store.MemOptions{SlotSize: 4*chunk.MiB, Slots: 64})
h := store.NewHybrid(mem, tieredDisk) // Close(h) closes both tiers
```

`Hybrid.Len` is O(mem slots): the mem tier is checked for duplicates against
the backing store's count. It exists for metrics/diagnostics, not hot paths.

### 3.6 Managed block ownership and direct fills

```go
type Lease struct { /* private data, owner, slot and generation */ }
func HeapLease(data []byte) Lease
func HeapLeaseWithRelease(data []byte, release func()) Lease
func (l Lease) HitTier() string
func (l Lease) Bytes() []byte
func (l Lease) Clone() Lease
func (l *Lease) Release()
type LeaseStore interface { Acquire(BlockKey) (Lease, bool, error) }
func Acquire(s Store, k BlockKey) (Lease, bool, error)
func AcquireContext(ctx context.Context, s Store, k BlockKey) (Lease, bool, error)
func (s *DiskStore) Acquire(k BlockKey) (Lease, bool, error)
func (m *MemStore) Acquire(k BlockKey) (Lease, bool, error)
func (t *Tiered) Acquire(k BlockKey) (Lease, bool, error)
func (h *Hybrid) Acquire(k BlockKey) (Lease, bool, error)
type Reserver interface {
    Reserve(context.Context, BlockKey, int64, Class) (Reservation, error)
}
func (m *MemStore) Reserve(ctx context.Context, k BlockKey, n int64, c Class) (Reservation, error)
func (t *Tiered) Reserve(ctx context.Context, k BlockKey, n int64, c Class) (Reservation, error)
type Reservation struct { /* private exclusive slot ownership */ }
func (r Reservation) Bytes() []byte
func (r *Reservation) Commit() (Lease, error)
func (r *Reservation) Abort()
func (r *Reservation) Detach() Lease
```

A `Lease` owns one reference. Move it by assignment, or call `Clone` to create
another owner; every owner calls `Release`. `Bytes` is a read-only view until that
release, with capacity restricted to valid bytes. Do not mutate it or concurrently
operate on the same lease variable. Different owners can read/release concurrently.
The zero value and repeated release of the same variable are safe. `HeapLease`
takes an existing buffer as immutable owned storage; the caller relinquishes
mutation. `HeapLeaseWithRelease` additionally invokes a non-panicking callback
once, after the final clone releases its bytes. It allocates one O(1) shared
reference record when the callback is non-nil; cloning/releasing is O(1) with no
payload copy. The callback must not access the released data. A nil callback
retains `HeapLease` behavior. This lets receive admission cover slow writers and
shared results after the backend fetch exits. `Reservation.Detach` freezes a
validated fill without publishing a cache entry, transferring its existing pin
in O(1) time/space. Stop writing before Detach, as before Commit. Each reservation
ends with exactly one Commit, Detach or Abort.
[ADR-0017](./adr/0017-share-active-disk-copies.md) defines `AcquireContext`.
Pass a non-nil context. It has the same results and cost as Acquire with
O(1) additional work and space per joining reader. An already canceled
call or a canceled wait for another disk copy returns a zero lease, false
and `ctx.Err()`. Cancellation leaves other consumers untouched. It cannot
interrupt file I/O, a pending write or a legacy lookup already in progress.
For a successful lookup, `Lease.HitTier` reports `ram`, `disk` (including
direct promotion) or the empty string for unknown sources or empty leases.
It takes O(1) time and space and does not probe the caches.
See [ADR-0018](./adr/0018-measure-lease-and-write-latency.md).
The generic `Acquire` wraps a legacy store's copy when needed.

`DiskStore.Acquire` refreshes recency and returns an immutable lease with
`true, nil` on a hit. It uses expected O(1) metadata work and O(n) time
and payload space to copy n bytes. Only the copy pins the disk slot. A miss
returns a zero lease, false and nil. A closed store returns `os.ErrClosed`
and a failed read wraps the file error. Both errors return a zero lease and
false, discarding any partially filled buffer.

[ADR-0016](./adr/0016-read-published-disk-ranges.md) defines `AcquireDiskRange`.

```go
func SupportsDiskRange(s Store) bool
func AcquireDiskRange(s Store, k BlockKey, start, end int64) (Lease, bool, error)
```

Eligibility takes O(1) time and space. A successful lookup returns an immutable
lease, true and nil with O(end − start) copying time and space. Misses and
unsupported stores return a zero lease, false and nil. Errors return a zero
lease and false, including closed files and failed reads. Release each hit.

`SupportsDiskRange` identifies eligible stores without probing a key.
`AcquireDiskRange` copies a nonempty block-relative interval [start, end) under a read pin
from a DiskStore or disk Tiered. Invalid bounds and short hits are errors.
Borrowed hits feed the sketch while pinning the slot, before file I/O.
A miss or unsupported store leaves admission for the normal whole-block path.
For full blocks occupying a slot of up to 32 MiB, intervals longer than
half the slot use the idle full-slot pool. This keeps capacity below twice the requested length.
Smaller reads and all short-tail ranges allocate exactly the requested length. Only the requested
bytes enter ReadAt, and the lease view has no spare capacity.
`TestAcquireDiskRange` checks the file offset and read length.
`TestDiskRangeAdmission` checks the borrowed hit count.

Memory Acquire/Clone/Release use O(1) space and expected O(1) metadata work.
`Tiered` prefers owned and feeds only borrowed accesses to TinyLFU. Disk Acquire
returns a copy. Overlapping whole-block disk leases can share one
in-progress copy of the same published slot. The group detaches on completion,
including errors. Each successful reader owns a lease. Deletion removes the
lookup before slot reuse, so a new publication cannot join the old group.
Mutable Get copies, client subranges and direct Hybrid promotions remain
independent. See `TestSharedDiskRead`.

Each DiskStore can retain up to eight idle full-slot buffers
(32 MiB total per arena at most). Only the last lease release can recycle a
buffer. Close drops the idle list and disables returns. Active leases, short
blocks and caller-owned Get copies are separate from that idle limit.
`TestDiskLeaseLifetime` checks reuse across clones, eviction and close.
Hybrid borrows RAM hits and can promote a disk hit directly (§3.5).
Disk storage is never exposed as an unpinned live reader.

`Reservation` is exclusive and unpublished: write only before `Commit`, which
transfers ownership to an immutable lease, or call `Abort`. A concurrent fill
never overwrites an existing key; its result can remain an uncached lease. An
owned publication removes borrowed visibility under the class-publication lock.
The class is ignored by an unclassified MemStore. Non-positive lengths return
`ErrEmptyBlock`, oversize returns `ErrBlockTooLarge`, and canceled waits return
`ctx.Err()`. Disk Tiered returns `ErrNoReservation` to select buffered ingress.

A reservation first uses a free slot or an unpinned eviction candidate, preserving
atomic TinyLFU victim admission. If all slots are pinned/filling it waits at most
2 ms, honoring cancellation, then rechecks capacity under the metadata lock before
returning `ErrNoSlot`. Coalesced release notifications cannot turn reusable
capacity into a false bypass; expiry never starts another wait. An admission rejection
returns that error immediately. This initial fixed wait is a pressure policy.
Callers may allocate a temporary buffer and bypass caching. No per-reader quota
or adaptive backoff is imposed. Generation-checked handles prevent a stale slot
identity from referring to a new occupant; callers must still obey ownership.

Delete hides an entry immediately. Pinned slots remain unavailable until the
last release. Among unpinned candidates the LRU is refreshed when a borrow ends;
a pinned candidate is skipped. `Close` rejects new operations with `ErrClosed`,
hides entries and releases payload segments after the final pin; active leases
remain valid. It never closes storage under a node handler (ADR-0003).
`TieredStats.SlotWaits` counts pressure waits and `WriteBypasses` counts failed
memory reservation due to pressure/admission. Temporary payloads, metadata,
retired pins and HTTP state remain separate from visible occupancy and RSS.

```go
l, ok, err := store.Acquire(cache, key)
if err != nil { return err }
if ok {
    defer l.Release()
    _, err = output.Write(l.Bytes()[offset:end])
    return err
}
```

## 4. Invariants & Guarantees

1. **Bounded indices**: disk lookup is O(1) average; memory's fixed indices are
   expected O(1), worst-case O(slots). Payload copies cost O(block bytes).
2. **Bounded capacity**: `Len() <= Slots`; published, filling and retired pinned
   slots share the same physical capacity. Memory pressure may decline insertion;
   eviction selects an unpinned LRU candidate without fragmentation.
3. **Copy on Get**: returned bytes are a fresh copy, unaffected by later eviction
   or reuse of the slot.
4. **Immutable keys**: `Put` on an existing key keeps the original bytes (only
   recency is refreshed).
5. **Tail blocks**: a block shorter than `SlotSize` is stored and returned at its
   exact length.
6. **Budget isolation**: borrowed churn never evicts owned blocks, and neither
   budget can exceed its own slot count.

## 5. Concurrency & Call Permissions

- `DiskStore` protects its index, LRU and slot reservations with short metadata
  operations. A hit pins a slot and refreshes recency before allocating the
  result and calling `ReadAt` outside the lock. A miss can proceed during
  unrelated I/O. Independent readers can copy the same slot concurrently. Overlapping
  whole-block `Acquire` calls on the same DiskStore entry can join one copy,
  refreshing LRU on every hit. Joining readers wait outside the mutex and
  share a read error. Their next lookup can retry.
- A writer reserves a free slot or removes the exact LRU victim selected by
  admission. Removal prevents new pins. Reuse waits for that slot's existing
  copies to finish. A deleted slot with readers returns to the free list on
  its last release. If all slots are reserved or retired, writers wait and
  recheck the index and capacity. These waits release the metadata mutex.
  Same-key waiters use a notification for that write. Only the last reader
  of an evicted slot signals its waiting writer. Ordinary hits leave capacity
  waiters asleep. `TestDiskVisibleReadDoesNotBroadcast` checks this isolation.
- `WriteAt` runs outside the metadata lock. A successful write publishes the
  complete block. Failure returns the slot to the free list. `Has` and `Len`
  count published blocks only. Lookups that return data, writes and deletes
  wait for an in-flight write of the same key. Tiered serializes disk changes
  across budgets by exact key. `Close` drains active copies and reservations
  before closing the file.
- `Get` returns caller-owned copies. `Acquire` returns immutable shared bytes
  pinned until explicit release; reservation bytes are exclusive until publication.
  `GetReader`, by contrast, hands back a reader **backed by the slot** and valid
  only until that slot is reused — and reuse follows **any** removal of the
  block, eviction *and* `Delete` alike: without a pin, a concurrent eviction or
  delete can tear the bytes mid-read, and a torn read is **silent** (no error,
  no generation check exists to detect one). Streaming a block to a socket
  therefore uses owned `Get` or a pinned `Acquire`, **not** an unpinned disk
  `GetReader` — the peer plane
  must never emit a torn block. `GetReader` remains for callers that hold the
  block's lifetime externally: disk `GetReader` does not pin its slot, so callers
  must serialize removal/reuse externally. Memory `Acquire` separately pins its
  physical slot, and disk `Acquire` leases an immutable copy that may be shared. Unpinned disk
  `GetReader` currently has no in-tree callers, which is deliberate.
- Verified with `-race` under concurrent Put/Get/Delete/Has with eviction churn.

## 5.1 Disk footprint and operational notes

- **Deterministic disk paths**: disk and Hybrid modes open `<cache-dir>/blocks.owned` and
  `<cache-dir>/blocks.borrowed`. The same paths are reused on every start, so
  restarts do not accumulate files.
- **Bounded by configuration, not by uptime**: `Open` sets the file to exactly
  `SlotSize * Slots`, growing *or shrinking* it. Lowering `-cache-size` therefore
  reclaims disk on the next start.
- **Sparse files**: the arena is grown by truncating up, which leaves a hole. `ls -l`
  reports the full configured size while `du` reports only the blocks actually
  written — the former is a reservation, not consumption.
- **One process per cache directory.** Two instances sharing a `-cache-dir` would
  corrupt each other's slots in any case; with `O_TRUNC` the second one wipes the
  first's arena on startup. `store.LockDir` guards against this: `cmd/dart`
  acquires an exclusive `flock(2)` in disk/Hybrid mode on `<cache-dir>/.dart.lock` before opening any
  store, so a second instance on the same directory fails fast at startup rather
  than silently destroying the first's cache. The kernel releases the lock if the
  process dies, so a crash never leaves a stale lock behind.
- **No cleanup of foreign files**: only the paths above are managed. Files left in
  the cache directory by anything else are neither read nor removed.

## 6. Determinism / Stability Contract

- Nothing here is on the wire; there is no cross-node or cross-version format to
  keep stable. The backing file layout is a private implementation detail and
  **not** persisted across restarts (§7), so it is free to change.

The additive managed-memory contract follows
[ADR-0010](./adr/0010-coalesce-directed-block-loads.md). Existing owned-copy APIs
and wire keys retain their contract. Memory reservation can decline under pins;
callers treat caching as best effort. These rules also apply to Hybrid's RAM tier.

## 7. Testing

Managed-memory regression coverage:

| Test | Property |
|---|---|
| `TestLeasePinsDeletedSlot` | active clones prevent reuse after deletion; short tails remain private |
| `TestReservationPublicationAndAbort` | unpublished fills, abort, direct slot publication and duplicate immutability |
| `TestReservationRechecksCoalescedCapacity` | simultaneous releases coalesced before waiters select still allow both reservations |
| `TestLeasePressureCancellationAndClose` | canceled reservations and close preserve active bytes |
| `TestLeaseSteadyStateAllocations` | zero warm borrow and metadata/payload reuse allocations after segment warmup |
| `TestFixedIndexChurnMatchesMap` | 50,000 deterministic random operations cross-checked against an independent map |
| `TestHybridAdmissionFalseWhenBothTiersDecline` | backing admission rejection plus pinned RAM returns false; memory-only admission still returns true |
| `TestReservationCloseBeforePublication` | closing an unfinished fill rejects publication and frees its arena |
| `TestHeapLeaseFinalRelease` | concurrent clones return temporary capacity exactly once, after the final owner releases |
| `TestReservationDetachRetainsUnpublishedSlot` | uncached immutable fill keeps its slot pinned without publication or copying |
| `TestTieredBorrowedLeaseSurvivesPromotion` | promotion preserves old readers, isolation and pressure counters |
| `TestLeaseConcurrentReuse` | concurrent borrowed-slot churn under race detector |


- **Results**: `go vet` clean; `go test` all pass; `go test -race` clean.
- **Coverage** is approximately **95%** of statements. The disk tests inject
  read and write failures, including partial reads on reused buffers. Disabled
  budgets implement `Put` and `putIfAdmitted` for interface compatibility.
  Normal Tiered writes decline a disabled class before calling those methods.
- **Note**: tests use `t.TempDir()`, which honors `TMPDIR`; in the sandbox export
  `TMPDIR=$PWD/.gotmp` (writes are restricted to the workspace).
- **Reproduce**:

```bash
export TMPDIR=$PWD/.gotmp   # plus the cache dirs from docs/README.md
go test ./internal/store/ -run '^$' -bench '^BenchmarkHybridPromotion$' -benchmem -count=3
go test ./internal/store/ -v -count=1
go test ./internal/store/ -race -count=1
go test ./internal/store/ -cover -count=1
go test ./internal/store/ -run '^$' -bench '^BenchmarkDiskLease$' -benchmem -count=3
go test ./internal/store/ -run '^$' -bench '^BenchmarkParallelDiskLease$' -benchmem -count=3 -cpu=6
```

### Test list (property each guards)

| Test | Property guarded |
|---|---|
| `TestPutGetRoundtrip` | store then retrieve identical bytes; Has/Len |
| `TestSharedDiskReadExcludesMutableAndPartialCopies` | mutable and range reads finish independently while a lease copy is paused |
| `TestSharedDiskReadCancellation` | cancellation detaches before file completion with or without surviving waiters, with one final buffer return |
| `TestSharedDiskRead` | six overlapping readers share one copy through deletion, replacement, shutdown or read failure, and failures allow retry |
| `BenchmarkParallelDiskLease` | file reads and aggregate time per request for concurrent same-key and distinct-key leases |
| `TestGetMiss` | miss returns `(nil,false,nil)` |
| `TestTailBlockShorterThanSlot` | short (tail) block stored/returned at exact length |
| `TestPutErrors` | empty and oversize blocks rejected; Len unchanged |
| `TestPutExistingKeyDoesNotOverwrite` | immutable-key contract |
| `TestEvictionLRU` | LRU victim chosen; recently-used survives; capacity held |
| `TestDiskLeaseLifetime` | only the last release enables reuse, clones and Get copies survive eviction, live leases survive Close |
| `TestDiskLeaseIdleLimit` | releasing twelve outstanding leases retains eight idle buffers |
| `TestDiskLeaseByteLimit` | idle capacity stays within 32 MiB and oversize leases bypass recycling |
| `TestDiskLeaseConcurrentReuse` | clones stay byte-exact under concurrent reads, eviction and recycling |
| `TestDiskLeaseDuringClose` | shutdown drains a pinned read and discards subsequent buffer returns |
| `TestDiskLeasePartialReadOnReuse` | partial reads into reused bytes expose no data and a retry gets only the new block |
| `TestDiskLeaseReadError` | failed reads release pins and short tails keep exact capacity |
| `BenchmarkDiskLease` | allocations and throughput of repeated 4 MiB disk lease hits with final release |
| `TestIndependentDiskIO` / `TestDiskPublicationIsKeyScoped` | independent lookups and writes progress during paused file I/O, including former publication stripe collisions |
| `TestDiskCopySurvivesSlotReuse` | a pinned copy keeps its bytes across deletion and eviction at one-slot capacity |
| `TestDiskWriteWaiters` | all eight duplicate writers resume after a successful or failed publication |
| `TestDiskReadWaitsForPublication` | the first waiting reader registers a key condition and receives published bytes |
| `TestDiskCloseDrainsIO` | shutdown drains outstanding reads and writes, including a failed read |
| `TestDiskCloseDuringPinnedEviction` | eviction waits for both readers and shutdown drains the writer even on final read failure |
| `TestDiskVisibleReadDoesNotBroadcast` | visible hits leave the capacity condition asleep |
| `TestDiskPendingWriterIsolation` | unrelated hits leave a real duplicate writer asleep until publication |
| `TestDiskCapacityWriterProgress` | a single-slot writer resumes after publication, rollback or shutdown |
| `TestAcquireDiskRange` | exact read offset and length, invalid bounds, short hits and file errors |
| `TestDiskRangeBufferReuse` | half-slot requests stay small, larger ranges reuse full buffers and expose only requested bytes until final release |
| `TestDiskRangeTouchBeforeIO` | a borrowed hit wins admission against a cold insertion while the range copy is paused |
| `TestDiskRangeShortTailBudget` | a clipped final block cannot consume a full buffer beyond its prefetch reservation |
| `TestDiskRangePin` | a read survives deletion and slot reuse without pinning through delivery |
| `TestDiskRangeEligibility` | only disk paths perform partial copies and Hybrid still promotes a whole block |
| `TestDiskRangeAdmission` | only a borrowed disk hit touches the admission estimator on the fast path |
| `TestDeleteAndSlotReuse` | delete semantics + freed slot reused without eviction |
| `TestCopyOnGet` | returned bytes are a copy, not aliased |
| `TestGetReaderStreams` | streaming read returns exact bytes/length, miss semantics, refreshes LRU |
| `TestGetReaderAfterClose` | streaming read after Close errors |
| `TestReopenStartsCold` | no persistence across restarts; the arena is rebuilt empty (previous run's bytes gone from disk) |
| `TestBadOptions` | invalid SlotSize/Slots rejected |
| `TestOpenFileError` | uncreatable path surfaces an error |
| `TestCloseIdempotent` | double Close is a nil no-op |
| `TestConcurrent` | concurrent ops with eviction churn (`-race`) |
| `TestSketchDoorkeeperAbsorbsFirstSighting` | a first sighting only primes the doorkeeper |
| `TestSketchUnseenKeyIsZero` | an unseen key estimates 0 |
| `TestSketchAdmitFavorsPopular` | hot candidate beats cold victim; unseen candidate loses to hot victim |
| `TestSketchDecay` | halving makes stale popularity fade |
| `TestSketchConcurrent` / `TestNextPow2` | concurrency (`-race`); size rounding |
| `TestTieredBadOptions` / `TestTieredSplitsCapacity` | option validation; default 80/20 split; intermediate shares retain ≥1 slot each |
| `TestSingleClassBudgetsAcrossBackends` | memory/disk/Hybrid owned-only and borrowed-only budgets; no disabled files, spillover, waits or cross-class eviction |
| `TestOwnedFractionUnsetAndExplicitZero` | zero-value API defaults to 80/20; explicit zero disables owned storage |
| `TestTieredRoundtripBothClasses` | both budgets store and serve; per-class stats |
| **`TestTieredBudgetIsolation`** | **200 borrowed inserts never evict any owned block** |
| **`TestTieredAdmissionRejectsOneShots`** | **one-shot candidates are refused; warm borrowed entries survive** |
| `TestTieredPutDefaultsToBorrowed` | plain `Put` lands in borrowed |
| `TestTieredPutClassExistingKey` | a borrowed put of an owned key is an admitted no-op (no duplicate) |
| `TestTieredGetReaderAndDelete` | streaming read and delete across both budgets |
| `TestClassString` / `TestTieredConcurrent` | class names; concurrent mixed-class ops (`-race`) |
| `TestMemBadOptions` / `TestMemRoundtrip` / `TestMemTailBlockAndErrors` | memory tier options, round trip, short blocks, rejects |
| `TestMemEvictionLRU` | memory LRU victim selection and capacity |
| `TestMemGetReturnsCopy` | callers cannot reach into a slab |
| **`TestMemSlabRecycledSafely`** | **a copy taken earlier stays intact after its slab is recycled** |
| `TestMemGetReaderAndDelete` / `TestMemPutExistingKeyKeepsOriginal` / `TestMemCloseIdempotent` | streaming read, immutable keys, idempotent Close |
| `TestMemConcurrent` | memory tier under eviction churn (`-race`) |
| `TestHybridWritesThroughToDisk` | a write reaches both tiers |
| **`TestHybridSurvivesMemEviction`** | **churning memory past capacity leaves every block readable from disk** |
| `TestHybridRecheckAfterRAMMiss` | a racing RAM publication avoids disk I/O even after backing eviction and counts once |
| `TestHybridConcurrentPromotion` | simultaneous hits for one disk entry displace at most one hot victim |
| `TestHybridMemoryBackingLease` | a memory backing budget remains reusable during delivery with and without hot-set pressure |
| `TestHybridOwnedFallback` | Get reads directly into independent mutable storage on pressure or a concurrent same-key fill |
| `TestLeaseHitTier` | direct promotion, a racing RAM hit, cloning, release and unknown heap sources retain the correct attribution |
| `TestHybridDirectPromotion` | owned and borrowed promotions deliver the same RAM slot, with pressure fallback and caller-owned Get copies |
| `TestHybridDeleteDuringPromotion` | an in-flight read remains valid without restoring a deleted block |
| `TestHybridCloseDuringPromotion` | shutdown drains active disk copies before closing RAM and leaves the lease valid |
| `TestHybridPromotionReadFailure` | a failed disk read exposes no hot entry and frees its private reservation for retry |
| `BenchmarkHybridPromotion` | allocation and copy cost while alternating two 4 MiB backing hits through one RAM slot |
| `TestHybridPromotesOnRead` | a disk hit is promoted into memory |
| `TestHybridGetReaderDoesNotPromote` | the streaming path does not buffer to populate memory |
| `TestHybridHasDeleteLenClose` / `TestHybridPutDefaultsToBorrowed` | cross-tier Has/Delete/Len; plain Put is borrowed |
| `TestHybridConcurrent` | concurrent mixed-class hybrid ops (`-race`) |
| `TestOwnedTrafficDoesNotDecayBorrowedEstimates` | owned reads never feed the borrowed estimator (no premature decay of warm entries) |
| `TestHybridMemHitsFeedBackingEstimator` | a mem-tier hit still feeds the backing Tiered estimator via Touch |
| `TestTouchSkipsOwnedKeys` | Touch is class-aware: owned mem hits never feed the borrowed estimator |
| `TestPutClassOwnedDropsBorrowedCopy` | promotion to owned drops the borrowed copy (one block, one budget) |
| `TestBorrowedPutClassOnOwnedKeyRefreshesRecency` | the owned-hit branch refreshes recency as promised |
| `TestPutClassFeedsEstimator` | insertion is an access: write-only patterns do not degenerate admission |
| `TestBorrowedAdmissionSerializesWithEviction` | concurrent admit+evict never exceeds the budget (`-race`) |
| `TestMemStoreLenCounterExact` | the O(1) `Len` counter is exact across Put/refresh/evict/Delete/Close (`BenchmarkMemStoreLen` pins O(1) at 10k slots) |

| `TestMemoryTieredBudgetsAndAdmission` | RAM class isolation, TinyLFU rejection, promotion, immutable copies, occupancy and close |
| `TestMemoryTieredValidationAndConcurrency` | invalid capacities/fractions and concurrent RAM class operations |
| `TestMemAdmissionRejectKeepsVictim` | rejected RAM candidate leaves its victim intact; ordinary LRU insertion still evicts |

## 8. Limitations & TODO

- **No warm restart**: the store starts cold every boot, and the arena is
  **rebuilt empty** (`O_TRUNC`) on open. Under DART's read-only semantics a cold
  cache is always safe — blocks are re-fetched from the origin, which is the source
  of truth — and it avoids serving stale/torn data after a crash. Because a
  reopened store can never reuse the previous run's slots, keeping their contents
  would buy nothing while leaving stale bytes readable on disk (including bytes
  fetched from an authenticated origin), so they are discarded. A WAL or per-slot
  commit header for warm restart is a future addition.
- **Metadata contention**: memory uses a short mutex for its bounded indices and
  reference/LRU updates, with no payload copy or I/O inside it. Sharding and NUMA
  placement remain future tuning work guided by measured contention.
- **Socket copy avoidance**: pinned memory serving avoids the cache's payload
  copy. Ordinary HTTP writes still use the kernel's normal copying socket path;
  vector writes and kernel zero-copy sends are separate future work. Disk
  GetReader remains unpinned, so disk serving uses owned bytes.
- **No hybrid admission coupling**: the memory tier uses plain LRU; it does not
  yet consult TinyLFU, so a one-shot block can transiently occupy a slab (it
  cannot displace disk contents, and the slab is recycled on eviction).
- **O_DIRECT**: not used yet; add for the disk tier when tuning the data path.
