# Changelog

All notable changes to DART are documented here. This project follows
[Semantic Versioning](https://semver.org/); the wire protocol (`Hash64`, the
HRW score formula, `ChunkKey`, and epoch framing) is called out explicitly in
every release's upgrade notes.

## [Unreleased]

### Changed

- Fill distribution parents in breadth-first order (#148, ADR-0019). Earlier
  readers take relay positions first. Upgrade all nodes for a common topology.
  The fanout defaults, HRW placement, chunk keys, epoch and wire format stay unchanged.

## [v0.4.2] — 2026-11-21

### Fixed

- Honor `-oci-digest-only` throughout block caching and peer routing. Distinct immutable objects with Distribution-shaped paths now retain separate URL identities in this mode (#112, #121).
- Preserve ordered content codings and the origin's content type when forwarding a response from an origin that ignores Range (#113, #119).
- Bound a credential-refusal retry by the backend flight limit and the caller's deadline and cancellation (#114, #120).
- Serialize concurrent owned/borrowed disk publication for the same block so it occupies one budget (#115, #122).
- Wait for the EndpointSlice handler to publish its initial snapshot. Startup can no longer overwrite a newer address update (#116, #123).

### Performance

- Hybrid RAM hits check disk membership without waiting for slot I/O, while retaining class-aware admission accounting (#117, #124).
- Converged peers can exchange just the responder's self-report using an optional v2 roster digest. Missing or differing digests receive the full roster. Direct probes, expiry and identity confirmation continue as before (#118, #125, ADR-0015).

### Upgrade notes

- With the default digest layout, v0.4.1 nodes can roll to v0.4.2. `Hash64`, HRW scores, `ChunkKey` construction and placement epoch framing are unchanged.
- **Clusters using `-oci-digest-only` must upgrade all participating nodes together.** The fix changes the object identity supplied to block placement for Distribution-shaped origin paths. Drain reads, stop the old peers, then start the new version with the same flag on every peer. Use the same coordinated procedure for rollback. Caches start cold.
- Upgrades from v0.3.x still require coordinated replacement across the peer v1/v2 boundary.
- Helm chart 0.4.2 targets appVersion v0.4.2. Build your images from the release tag, then set `image.repository` and `image.tag=v0.4.2`. The chart defaults to `dev` for local source builds.

## [v0.4.1] — 2026-11-20

### Fixed

- Prevent stale roster gossip from resurrecting expired member IDs (#108, #109,
  ADR-0014). Third-party identities remain unpublished probe candidates until
  directly confirmed. This fixes persistent AZ-to-B duplicates after identity
  replacement and offline members repeatedly returning to the membership list.
  Genuine inbound/outbound rejoins and the existing forgetting grace period remain.

### Upgrade notes

- Peer v2 fields, epoch encoding, placement hashes and flags are unchanged from
  v0.4.0. Upgrade every node to obtain cluster-wide convergence: older observers
  can still re-admit stale identities. Indirect discovery may take one extra
  refresh before publication. Previously confirmed departed IDs remain visible
  until the forgetting grace period expires (default 60 seconds, plus refresh).
- Helm chart 0.4.1 targets appVersion v0.4.1; image.tag remains `dev` for source
  builds. Build and deploy version-stamped images from this tag. No container
  registry images are published by this release.
- Upgrades from v0.3.x still require the coordinated drain and replacement
  procedure described in docs/k8s.md; do not mix peer v1 and v2 nodes.

## [v0.4.0] — 2026-11-09

### Added

- Expose block HTTP attempts by topology target and published reader snapshot
  sizes to diagnose startup distribution without per-connection traffic capture.

- Configure the preferred owner with `-root-fanout` (default 1), independently
  of descendant `-fanout` (default 2), reducing normal first-hop replication
  (#100, ADR-0011). Hedging, root fallback and snapshot churn remain unrestricted
  by this topology setting.

- Support ordinary, root-only and non-root peers (#95, ADR-0009). Chunk owners
  anchor distribution; root-only peers have no local client listener, while
  non-root peers obtain blocks, Size/Range metadata, Registry control responses
  and Range-unsupported passthrough through supply roots. Owner misses fetch
  origin directly; replica/reader cache probes are not introduced.
- Allow owned-only (`-owned-fraction=1`) and borrowed-only (`=0`) budgets in
  memory, disk and Hybrid modes. Disabled-class writes are skipped without
  taking capacity from another class or the Hybrid hot set.
- Bound live temporary block buffers with `-receive-bytes` and `-receive-loads`,
  retaining admission until the last reader releases shared results. Add live
  receive/pressure metrics and role-aware admin membership/placement output.
- Support heterogeneous Helm workloads sharing one discovery Service; existing
  seed-plus-roster discovery carries roles in both directions.

### Fixed

- Settle canceled peer requests neutrally: release probe admission without
  erasing failures or falsely recovering a circuit (#104, ADR-0013). Apply the
  same accounting to block reads, roster exchange and delegated-origin bodies;
  client-owned timeouts still count as failures.

- Publish new tracker readers immediately and refresh active client snapshots
  with bounded, demand-driven backoff (#102, ADR-0012). Concurrent JOINs share
  one request; departures remain tick-batched and no background polling is added.

- Coalesce normal block misses across relay hops (#97, ADR-0010). Include eligible
  self in local reader trees and preserve strictly earlier parent/ancestor edges.
  Terminal supply remains independent of waiting relays; cold requests crossing
  membership ordering epochs fall back to supply while warm bytes remain usable.
- Keep caller cancellation of delegated origin requests from opening a healthy
  supply root's circuit; internally imposed header timeouts still count as failures.

- Serve valid cached blocks independently of current root-only ownership; retain
  key/URL validation and cold role restrictions. Owned-copy demand retries skipped
  speculative fills. Root hedges rejected before buffer admission remain eligible
  for fallback after the active contender releases capacity.

### Packaging and documentation

- Align the Helm chart version/appVersion with 0.4.0/v0.4.0 and document the
  coordinated upgrade from v0.3.0, including heterogeneous workload groups.
  The default image tag remains `dev`; build version-stamped images from source
  and select `image.tag=v0.4.0` for a release deployment.

### Upgrade notes

**v0.3.0 and v0.4.0 peers must not share a serving cluster**, including clusters
where every node is ordinary. Drain client traffic, stop the old peer workloads,
replace all participating binaries and check membership before resuming traffic.
Caches restart cold in every backend. See the
[deployment upgrade procedure](./docs/k8s.md#upgrading-from-v030-to-v040).

- The default root degree changes to 1. Set `-root-fanout` equal to `-fanout`
  on all nodes to retain the uniform tree. Upgrade all participants before
  enabling the new shared configuration. No Hash64, HRW, ChunkKey, membership
  epoch framing or peer wire fields change for this option.

- Coordinated upgrade required: peer block/roster paths use v2, roles participate
  in a new membership epoch, and owner-rooted trees change routing even for
  all-ordinary clusters. Drain traffic and replace all participating binaries
  before resuming it. Old role-less peers do not join the new roster protocol.
- Hash64, HRW scores, ChunkKey and digest identities are unchanged. Cache backend
  and capacity remain node-local; root-eligible peers must reach all configured
  origins in the namespace. Existing trusted-cluster assumptions remain.
- Temporary receive defaults are 64 buffers and max(256 MiB, block size).
  Exhaustion waits at most 2 ms before failing a load; speculative fills skip
  instead and retry on demand. These are capacity guardrails, not benchmark
  tuning; configure them for the required uncached concurrency. They are not
  a process RSS limit.

## [v0.3.0] — 2026-11-06

### Highlights

- Manage memory cache blocks in segmented arenas with fixed reusable metadata
  and chunk/descriptor/block indices (#87, ADR-0008). Node reads borrow immutable
  pinned blocks; supported peer/origin ingress fills unpublished slots directly,
  validates complete blocks and publishes without an intermediate payload copy.
  Shared readers retain leases, and long ranges reuse bounded prefetch workers.
  Slot pressure waits briefly, then serves through a temporary buffer without
  caching. Existing owned-copy APIs, disk/Hybrid policy, cache flags, wire keys
  and HTTP/1.1 framing remain compatible; no epoch change is required.

- Add `-cache-mode=memory|disk|hybrid` (#85, ADR-0007). Memory mode uses RAM-only
  class budgets sized by `-cache-size` without files, directories or cache locks.
  Hybrid remains the default; its `-mem-size=0` behavior remains compatible.

- Replace cut-through relaying with validated whole-block peer responses, and add
  bounded ordered prefetch for blocks covering long client ranges (#83, ADR-0006).
  Default window: 2 blocks; node speculative budgets: 64 MiB and 16 loads/results.
  Use `-prefetch-window=1` for serial reads. Cold multi-hop startup now waits for
  whole-block transfers; paths, addressing and placement remain unchanged.

### Fixes

- Coalesce buffered P2P block misses through validation and cache publication,
  avoiding repeated full-block transfers for concurrent sub-block ranges (#81).
  Preserve independent waiter cancellation, caller-owned buffers, per-URL
  failure retries, relay hop progression and actual wire-byte accounting.
- Unpublish completed origin fetch flights before waking waiters, preventing
  later callers from joining a completed failed flight (#69).
- Preserve escaped origin paths in fallback cache identities; encoded slashes
  and separators no longer conflate different immutable objects. Digest
  recognition respects encoded path boundaries.
- Scope size/Range metadata and probe singleflight to each origin endpoint,
  while retaining digest-keyed block deduplication across origins.
- Abort committed peer streams on source errors or known relay geometry
  mismatches so a partial chunked response cannot look like a successful block.
  Quarantine parents serving invalid block geometry so retries can use origin.
  Record transport/validation outcomes with admission-generation permits so
  older in-flight completions cannot undo quarantine or consume new probes.
  Wait for all admitted half-open probes before recovering, preserving a
  sibling protocol failure even when another probe succeeds first.
  Decline inconsistent block key/Origin URL pairs before cache or upstream access
  so malformed requester addressing cannot quarantine honest parents.

### Packaging and documentation

- Build release images with Go 1.27.3 while retaining Go 1.22/stable compatibility
  checks for the main module and separate Kubernetes provider module.
- Update the Helm chart version/appVersion to 0.3.0/v0.3.0. The default image tag
  remains `dev` for source builds; set `image.tag=v0.3.0` for a tagged build.
- Correct memory-budget guidance: RAM cache arenas count toward Go-managed
  memory. Budget `GOMEMLIMIT` for cache payloads and overhead, and leave further
  headroom in the container limit.
- Add Architecture Decision Records and a documentation floor covering the
  package index, documented tests, exported API coverage, canonical statements,
  ADR links and evidence anchors.

### Upgrade notes

Digest keys, ChunkKey, HRW and their golden vectors are unchanged. Fallback
identities for affected non-digest paths now use the escaped path rather than
the decoded path; upgrade all nodes together when serving such URLs. Cache
stores restart cold. Each new endpoint now needs its own one-byte capability
probe even when another endpoint has already populated the digest cache.


Whole-block relays validate each block before sending it; cold multi-hop startup
waits for complete blocks. Long Range reads use bounded in-range prefetch by
default; `-prefetch-window=1` selects serial reads. The default cache mode remains
Hybrid. In memory mode `-cache-size` sizes the RAM class budgets, while `-mem-size`
and `-cache-dir` are ignored. All modes restart cold. Memory capacity bounds
payload slots rather than total process RSS.

The v0.3.0 cache/backend changes retain the existing peer HTTP/1.1 framing and
placement derivations. The affected escaped-URL identity change above is the
coordinated-upgrade exception; do not assume every v0.2.0 deployment can roll
through a mixed-version window unchanged.

### Verification

Main and separate `providers/k8s` modules: vet, race tests, coverage tests and
builds pass. Independent chunk/hashring/cluster golden references and all eight
documentation checks pass. CI covers Go 1.22 and stable Go, both container targets,
and Linux cross-builds. Version-stamped static `dart` and `dart-k8s` binaries are
built for linux/amd64 and linux/arm64; amd64 startup and HTTP reads are checked
in memory, disk and Hybrid modes. ARM64 binaries are cross-built, not executed.

## [v0.2.0] — 2026-08-26

The first release since v0.1.0: **30 merged fix PRs** (#23–#44, #47, #48,
#56–#61) plus packaging and discovery additions that landed as direct commits.
No breaking changes; rolling upgrades from v0.1.0 are safe for well-formed
inputs (see Upgrade notes).

### Highlights

- First tag containing the **Helm chart** (`deploy/helm/dart`) and **Fluid**
  ThinRuntimeProfile/Dataset samples (`deploy/fluid`).
- First tag containing the **Kubernetes EndpointSlice discovery** module
  (`providers/k8s`, a separate Go module keeping the main module
  dependency-free) and the `dart-k8s` command.
- The minimalist design assumptions the cache semantics rest on are now
  documented in one tracked place (`docs/design-assumptions.md`, #28).

### Additions

Four changes were committed directly (no PR) on 2026-08-13:

- `2a53b2b` — `internal/node` extracted from `cmd/dart`; EndpointSlice
  discovery added as the separate `providers/k8s` module with the `dart-k8s`
  binary.
- `8e6a6a3` — Helm chart for the DaemonSet shape (discovery.mode=dns|k8s) and
  Fluid ThinRuntimeProfile + Dataset samples.
- `b2b7d5b` — engine passes non-range origins straight through, uncached.
- `f21f05d` — tracker evicts idle file entries.

### Fixes

- **engine / fetch data path**: validate relayed block length against geometry
  before caching (#23); fail the size probe loudly when a 206 hides the total
  (#25); bound the shared flight, cancel-aware joiner retry (#26); six audit
  fixes — relay decline, hedge metrics, estimator, reader cache, stream
  fallback, empty object (#33); past-EOF blocks error loudly, RFC-clamped tail
  206 accepted (#38); reject suffix ranges on empty objects (#56); wait
  coalescing joiners inline, one worker goroutine per flight (#60); reject peer
  block indices that overflow signed range geometry (#61); redact credentials
  from transport errors and the startup banner (#29).
- **peer transport**: stop charging caller cancellation to the circuit
  breaker; bound breaker state (#30); hard-bound the breaker map under
  failed-address churn (#58); reject invalid `X-DART-Hop` values at both
  servers (#57).
- **cluster / membership**: credit liveness to the answering member's ID, not
  the dialed address (#24); hearsay liveness, publication races, and
  dedup-priority fixes (#35); member-ID alphabet guards the epoch framing;
  lifecycle/tracker docs (#44); report invalid roster IDs via OnError; assert
  the epoch-collision regression unconditionally (#47).
- **store / metrics**: scope the TinyLFU estimator to borrowed traffic;
  class-migration and admission fixes (#34); O(1) MemStore.Len via an atomic
  counter and HELP text escaped per the Prometheus text format (#41).
- **node lifecycle**: lifecycle hardening, flag validation, exact byte sizes,
  routed+throttled diagnostics (#40); closeable admission gate — the store is
  never closed under a live handler (#48).
- **registry mirror**: document the real credential rule for the token realm
  (#32); client-credential precedence, digest-classifier alignment, path
  encoding, token-cache hygiene (#39); detach the token singleflight from the
  leader's context (#59).
- **tracker**: clamp client-supplied lease TTL; guard duration overflow (#27).
- **wire-adjacent hardening**: separator exclusion, fallback query stripping,
  score-comment honesty (#36); golden reference implementations committed for
  hashring/chunk/cluster, weighted-rank goldens, zero-alloc tree navigation
  (#37).
- **docs / posture**: trusted-origin assumption for digest-keyed caching (#31);
  the design-assumptions document (#28); `dart_block_fetch_seconds` inclusion
  rules (#42); least-privilege RBAC, staleness posture, identity-flags pointer
  (#43).

### Upgrade notes

Rolling upgrades from v0.1.0 are safe: all wire-protocol derivations — the
`Hash64` construction, the HRW `score` formula, the `ChunkKey` mix sequence,
and the epoch framing bytes — are **byte-identical** to v0.1.0 for well-formed
inputs. Two derivations changed for edge inputs only:

- Unparseable or scheme-less fallback URLs now cut the query/fragment, and
  derived object identities strip a literal 0x1F byte (reachable via a
  percent-encoded `%1F` in the path). A mixed-version cluster may split cache
  identity for such malformed URLs — extra origin fetches, no correctness
  impact (content still comes from the same origin; digest-addressed content
  stays verified).
- The duplicate-ID dedup winner in `NewView` now follows the lifecycle rank
  Ready > Suspect > Joining > Leaving. This is only reachable when the same
  member ID appears with different states in one input — realistically a
  duplicated ID in a static `-peers` list.

Peer-facing rejections (`X-DART-Hop` validation, the `MaxBlockIndex` bound)
only affect traffic a v0.1.0 peer never legitimately produces.

No configuration changes are required. The Helm chart bumps `appVersion` to
`v0.2.0`; chart version moves to 0.2.0.

### Verification

At the tagged commit: `go vet ./...` clean; `go test ./... -race -count=1` —
all packages pass; `go test ./... -cover -count=1` — all pass; GitHub Actions
CI green.

## [v0.1.0] — 2026-08-06

Initial tagged release: read-only P2P cache node with weighted-HRW placement,
preorder distribution tree, two-tier block store, registry pull-through
mirror, dependency-free Prometheus exporter, and K8s/DNS discovery wiring.
