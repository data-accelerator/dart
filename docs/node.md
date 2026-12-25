# `internal/node`

Node assembly: everything a DART command needs — flag parsing, store/engine
construction, the client/peer/admin HTTP planes, peer discovery wiring — behind
one `Run` function, so that a binary is a thin shell that only chooses which
discovery schemes it links.

- Source: `internal/node/node.go`, `internal/node/scheme.go`, `internal/node/discover.go`, `internal/node/size.go`
- Tests: `internal/node/node_test.go`, `internal/node/scheme_test.go`, `internal/node/discover_test.go`, `internal/node/size_test.go`
- Import path: `github.com/data-accelerator/dart/internal/node`
- Used by: `cmd/dart`, `providers/k8s/cmd/dart-k8s`

## 1. Overview

`cmd/dart` used to own node construction directly. It was extracted here so that
**discovery can be extended by binaries, not by this repository's dependency
list**: the Kubernetes EndpointSlice scheme needs `client-go`, which the main
module refuses to carry (its `go.sum` stays empty). The split that makes this
work:

- `internal/node` holds all assembly logic and the *scheme dispatch point*
  (`DiscoveryScheme`), and depends only on the standard library plus
  `internal/*`.
- A command (`cmd/dart`, `providers/k8s/cmd/dart-k8s`) passes the schemes it
  ships to `Run`. Because Go's `internal/` visibility is decided by import-path
  prefix, a module at `github.com/data-accelerator/dart/providers/k8s` may
  import `internal/node` — no public API surface had to be exported.

`-root-fanout` defaults to 1 and `-fanout` to 2. Shared flag parsing and
assembly forward both to engine options for both command variants. Both use the
breadth-first layout from ADR-0019.
Root fanout must be positive on the CLI; the engine API zero value selects 1.
All workloads in a cluster use the same pair; role discovery does not carry
node-specific branching factors.

Flags, origin-resolution modes, the registry mirror dispatch and P2P wiring
behave exactly as documented in [dart.md](./dart.md); this document covers only
what is new: the assembly API and the scheme mechanism.

The Docker build uses Go 1.27.3 for both command variants, with `CGO_ENABLED=0`
and a build-time `main.version` stamp. The module's Go 1.22 compatibility floor
remains covered separately in CI alongside stable Go. Updating the release
builder does not change the module floor or discovery-scheme registration.

## 2. Concepts

| Term | Meaning |
|---|---|
| scheme | The `<name>` in `-discover=<name>:<spec>`; selects a `DiscoveryScheme`. |
| spec | The scheme-specific remainder of the `-discover` value (`<name>:<port>` for dns, `<namespace>/<service>` for k8s). |
| seeder lifecycle | A seeder that watches something (an informer) needs a background goroutine; the convention below starts it. |

Registration is **explicit**: schemes are a `Run` argument, never an `init()`
side effect or a global registry, so what a binary accepts is visible in its
`main` and testable as data.

## 3. Public API

### 3.1 `Run`

```go
func Run(args []string, out io.Writer, version string, schemes ...DiscoveryScheme) error
```

The node's whole lifecycle: parse flags (`args`, without argv[0]; parse errors
and usage go to `out`), build the node, serve until `SIGINT`/`SIGTERM`, then
shut down with a 10s drain **per server, concurrently** (a slow client drain
cannot starve the peer/admin shutdowns). If one server dies early (e.g. a bind
failure), the siblings are shut down before `Run` returns — nothing keeps
serving over the closed store. Discovery diagnostics go to `out`, throttled to
one line per minute with a suppression count. `version` is what `-version`
prints — commands stamp
theirs via `-ldflags "-X main.version=..."` and pass it through.

**Handler-lifetime contract** (the precise statement behind "nothing keeps
serving over the closed store"; established by
[ADR-0003](./adr/0003-shutdown-safe-join-contract.md)): every server handler runs behind a closeable
**admission gate** — a mutex-serialized counter, not a WaitGroup, so "admit +
count" and "close admission" cannot interleave (an `Add` after the count hit
zero racing `Wait` would be outside the WaitGroup contract). A server whose
drain exceeds its budget is force-closed: the gate closes first (new requests
get 503 without touching the store), connections close, then the handlers that
had already been admitted are joined for up to a 2s grace — `Server.Close`
closes connections but does not join handler goroutines, hence the explicit
wait. If the grace expires with a handler still live, `Run` returns **without
closing the store or releasing the cache-dir lock** and logs the abandon:
closing a store under a live handler would be use-after-close (its contract
says "must not be used afterwards"), while leaving them open is reclaimed by
the OS when the command exits — and the held lock keeps another node from
opening the cache dir meanwhile. In practice every dart handler unwinds on
request-context cancellation, so the abandon path is only reachable by a
handler that ignores cancellation past 10s drain + force-close + 2s grace.

`schemes` is the discovery-scheme table for `-discover`; see §3.2. Errors from
flag parsing, validation, store/engine construction and `ListenAndServe` are
returned, not logged-and-continued.

Node assembly mounts `peer.Server.Borrow` with `Engine.PeerLeaseSource`: peer success begins
only after a complete validated block is available. `-prefetch-window`,
`-prefetch-bytes` and `-prefetch-loads` configure the shared engine budgets;
client and registry front-ends therefore share speculative admission. Request-owned
workers join inside Serve before the handler admission gate is released (ADR-0010).

Cache assembly selects `memory`, `disk` or default `hybrid` (ADR-0007).
`cache-size` sizes each backend; only Hybrid consumes `mem-size`. Memory mode
opens RAM Tiered stores directly and its closer owns no directory lock. Every
mode uses the same handler/store safe-join contract from ADR-0003. Cache startup
errors close any already acquired resources. The startup banner reports mode and
capacity, with no unused cache-directory path in memory mode.

### 3.2 `DiscoveryScheme`

```go
type DiscoveryScheme struct {
    Name  string                                  // as written in -discover=<Name>:<spec>
    Usage string                                  // help-text rendering; empty -> "<Name>:<spec>"
    New   func(spec string) (cluster.Seeder, error)
}

var DNSScheme    = DiscoveryScheme{Name: "dns", ...}    // -discover=dns:<name>:<port>
var StaticScheme = DiscoveryScheme{Name: "static", ...} // -discover=static:<a>,<b>,...
```

Dispatch: the value of `-discover` is cut at the first `:`; if the head names a
registered scheme, its `New` receives the spec. Otherwise the value falls back
to `cluster.ParseSeeder`, which keeps the historical behaviors working with no
registration at all: `dns:`/`static:` resolve, and a bare `a:port,b:port` list
is a static list. The fallback can never reach code the module does not contain
— `k8s:` only gains meaning when its scheme is registered (it otherwise parses
as one odd static address whose dial failures surface via discovery's error
reporting).

**Seeder lifecycle convention**: a seeder built by `New` that needs a background
lifecycle should expose `Run(context.Context)`; `node.Run` starts it alongside
the discovery loop and expects it to return on cancellation. The assertion is
structural (`interface{ Run(context.Context) }`), so seeders need no extra
import. Seeders without one (DNS, static) implement only `cluster.Seeder`.

### 3.3 `RosterRoute`

```go
const RosterRoute = peer.RosterPath
```

The exact path the roster server is mounted on (no trailing slash, so a
`ServeMux` does not shadow the `/peer/` block routes).

Dynamic discovery includes the digest of the caller's current published view in
each outbound exchange. On a digest match the server returns its full self
entry. See [ADR-0015](./adr/0015-exchange-matching-rosters.md).

## 4. Invariants & Guarantees

- **What a binary accepts is enumerable**: `-discover`'s help text is rendered
  from the registered schemes (`Usage` fields), so `--help` always reflects the
  linked set.
- **Backward compatibility**: existing `-discover=dns:...`, `=static:...` and
  bare-list values resolve identically with zero registered schemes.
- **No hidden global state**: no `init()` registration; two `Run` callers with
  different scheme sets do not interfere.
- In disk/Hybrid mode one `-cache-dir` means one node (the store lock predates this package;
  see dart.md §5).
- **The origin HTTP client is bounded**: the transport requires response headers
  within 30s (an origin that accepts and goes silent must fail, not hang), and
  each coalesced flight is bounded by `fetch.MaxFlight` (default 10m). The body
  itself has no whole-request timeout — whole-object passthrough streams may
  legitimately run long.
- **The startup banner never prints credentials**: userinfo embedded in
  `-origin`/`-registry` is stripped before the banner is written to stdout
  (container logs).

## 5. Concurrency & Call Permissions

- Disk/Hybrid instances cannot share a cache directory. Memory mode has no
  cache-directory dependency. `Run` is expected to be called once,
  from `main`; it blocks until shutdown.
- `DiscoveryScheme.New` is called at build time (single goroutine). A seeder's
  `Run` and `Seeds` are invoked concurrently once serving starts and must be
  goroutine-safe.
- Returned seeders are owned by the node; callers must not retain or mutate
  them.

## 6. Stability Contract

- ADR-0007 defines node-local backend selection and unchanged Hybrid defaults;
  disk-directory ownership applies only to modes with disk resources.


- The flag set, `-discover` value syntax and the fallback behavior are the
  command-line contract; changing them breaks deployments.
- `DiscoveryScheme` is `internal/`: its shape may evolve with the in-repo
  providers. It is deliberately *not* a public plugin API — an out-of-repo
  provider would need a deliberately narrowed exported seam (e.g. a future
  `pkg/discovery`), which is a separate design decision.

Node peer serving uses `Engine.PeerLeaseSource` and `Server.Borrow`. Client and
peer writes retain immutable memory blocks until completion; direct peer/origin
fills publish only after validation. All request-owned workers and shared origin
backends are joined before their last serving owner exits (ADR-0010), retaining
ADR-0003's store-close ordering. Lease ownership itself adds no flag, wire setting or epoch; the role and
ordering-epoch protocol changes follow ADR-0009 and ADR-0010.

Admin assembly forwards the configured local role independently of discovery
state; `/admin/members` and `/admin/ring` expose the role-filtered supply set.

Temporary block receive capacity is forwarded from `-receive-bytes` and
`-receive-loads` into `engine.Options.ReceiveBytes/ReceiveLoads`, independently
of cache and speculative prefetch budgets. Engine construction validates these
limits; the detailed admission/lifetime contract is in docs/engine.md §3.5.1.

## 7. Testing

- **Results**: `go vet` clean; `go test` all pass; `go test -race` clean.
- **Coverage**: **93.4%** of statements (the tests moved here with the code from
  `cmd/dart`; the uncovered remainder is the blocking serve loop and signal
  handling).
- **Reproduce**:

```bash
go test ./internal/node/ -v -count=1
go test ./internal/node/ -race -count=1
```

### Test list (property each guards)

`TestConditionalRosterOverHTTP` checks compact and full responses over TCP,
address-only changes, caller restarts, bidirectional contact and v2 fallback.
`BenchmarkConvergedRoster` compares pooled full and matching exchanges at
8, 64 and 256 members and measures request plus response HTTP bytes.

`TestDiscoveryIdentityReplacementOverHTTP` exercises roster response identity,
wire decoding and dynamic admission together: AZ replaced by B expires despite
stale rosters, a restarted observer excludes AZ, and a real AZ rejoin succeeds.

Discovery regression coverage for ADR-0009 includes
`TestDiscoveryMixedRolesConvergeAndChange`: real HTTP roster exchange, DNS/static
seeds, inbound-only discovery, restart role changes and epoch convergence.
`TestDiscoveryRejectsLegacyRoster` proves that a v1-only peer is not silently
admitted as an ordinary v2 member. See [k8s.md](./k8s.md) for shared-Service
configuration across role-specific workloads.

The pre-extraction tests are listed in [dart.md §4](./dart.md); they now live in
this package (`node_test.go`, `discover_test.go`, `size_test.go`). Added with
the extraction:

| Test | Property guarded |
|---|---|
| `TestResolveSeederDispatch` | registered scheme receives the spec; dns/static/bare fall back unregistered; a nil constructor is a loud error, not a panic |
| `TestUnregisteredK8sSpecDoesNotMatch` | `k8s:` without the scheme never reaches Kubernetes code (static fallback) |
| `TestSchemeUsage` | help text lists registered schemes, historical text when none |
| `TestRunPrintsVersion` | `-version` prints the version passed to `Run` |
| `TestSelfIDRejectsControlBytes` / `TestParsePeersRejectsControlByteIDs` | control-byte member IDs rejected at `-self-id` and `-peers` (epoch-framing safety) |
| `TestWildcardAdvertiseRejected` | explicit wildcard `-peer-advertise` values are rejected (incl. IPv6 long/zoned forms); loopback stays valid |
| `TestSingleClassCacheConfiguration` | explicit zero/one shares allow one-block memory/disk/Hybrid caches without disabled-class spillover |
| `TestRootFanoutFlagsAndRouting` | root default/override/rejection and actual node HTTP routing, including terminal fallback after a reader miss |
| `TestOwnedFractionFlagValidation` | an explicit out-of-range or non-finite `-owned-fraction` fails startup |
| `TestParseByteSizeExact` | plain byte counts are exact above 2^53; overflow errors |
| `TestDiscoveryErrorsRoutedAndThrottled` | discovery errors go to `out`, one line/minute with a suppression count |
| `TestOutWriterIsSerialized` | all out writes are serialized through the lockedWriter |
| `TestEarlyListenerFailureShutsSiblings` | an early bind failure shuts down the peer/admin servers before Run returns |
| `TestAdmissionGateRejectsAfterCloseWithoutCounting` / `TestAdmissionGateStress` | the admission gate rejects post-close entries without touching the count; 20 rounds of concurrent enter/exit/close/wait under -race |
| `TestServerSetAbandonsWedgedHandler` / `TestServerSetJoinsCooperativeHandler` | a handler ignoring cancellation is abandoned (not closed-under) after drain+grace; a cooperative handler is joined cleanly |
| `TestFinishRunLeavesStoreOpenWhenAbandoned` | abandon path: store/cache-dir lock deliberately left open (LockDir still fails); clean path: lock released |
| `TestRedactURLUserinfo` | the startup banner strips URL userinfo (no credentials in logs) |
| `TestBuildKeepsSeederForLifecycle` | the built node retains its seeder and its optional `Run(ctx)` stays assertable |
| `TestSchemes` (in `cmd/dart` and `providers/k8s/cmd/dart-k8s`) | each binary wires exactly its intended scheme set |

`TestNodePeerWaitsForCompleteBlock` exercises shipped node assembly against a
partially sent then interrupted parent: no early response escapes, and origin
fallback produces a complete Content-Length response.

| `TestCacheModesAndRestart` | mode selection, file-backed compatibility, RAM occupancy and cold reopen |
| `TestCacheModeValidationAndFlags` | mode/capacity/fraction errors, flags/defaults, legacy mem-size=0 and memory banner |
| `TestMemoryOnlyNodeOriginAndPeer` | all nine root/leaf backend pairs, exact bytes, warm reuse, admin/metrics and unusable memory cache paths |

## 8. Limitations & TODO

- The serve loop and signal handling remain integration-tested only (a manual
  run / `deploy/verify.sh`), as before the extraction.
- Scheme dispatch cuts at the first `:`; a spec therefore cannot itself start
  with something that looks like a scheme prefix (no current scheme needs one).

### Tree-role assembly

ADR-0009 defines `-role ordinary|root-only|non-root` (default `ordinary`).
Restricted roles require P2P configuration. Discovery advertises the configured
role in both directions. Static lists use `id@host:port#role`, with an omitted
suffix meaning ordinary; every node must configure the same membership roles,
and the local entry must agree with `-role`. Root-only assembly does not create
a client listener; peer and operational handlers remain available.
`TestRoleConfiguration` covers flag/static-role parsing and IPv6 addresses;
`TestRootOnlyHasNoClientHandler` checks root-only assembly and inconsistent or
standalone role rejection. These assembly rules accompany the engine routing
contract; a role must not be used as a substitute for source-access enforcement.

Non-root nodes have no local origin backend. Their
Registry control requests use `Engine.OriginTransport`; redirect following also
uses this transport, so a local client is not sent to an origin/CDN URL to finish
the pull. Blob data retains the block/cache/tree path. Range-unsupported requests
use the engine's delegated opener. Root-capable nodes expose terminal origin and
metadata services on the peer listener; root-only nodes need no client listener
to provide them. Registry operator credentials and token exchanges are used on
the supply root. Non-root operator credentials do not replace root configuration.
Registry authentication uses the existing transport semantics. Roles express
operational capabilities within the trusted cluster (A2), not security identities.

`TestNonRootRegistryAndPassthroughUseSupplyRoot` builds real nodes and HTTP
listeners, with credentials only on the root, and exercises manifest GET/HEAD,
manifest redirects, token exchange, blob reads, Range-unsupported GET/HEAD,
cross-endpoint redirects and root outage. Warm blob
reads survive the outage; uncached control requests fail without direct fallback.
