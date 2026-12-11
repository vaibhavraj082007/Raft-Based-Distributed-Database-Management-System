# Stage 4 — Linearizable 5-Node Replicated KV Store

**Status:** Complete (approved 2026-12-11). 4A, 4B, and 4C complete and approved.
**Date:** 2026-12-09.
**Scope:** Wire the approved Raft and storage actors into one replicated KV
replica, add durable exactly-once client sessions, serialize linearizable reads
through the Raft log, add a Porcupine history adapter, and build the `kv` and
`bank` chaos scenarios with conservation, deduplication, convergence, golden
traces, and a 10,000-seed stress target.
**Depends on:** Stage 3 complete and approved (commit `20bb54f`), Stage 2
complete and approved (commit `c8bac13`).
**Approval gate:** The plan was approved and implementation proceeded one
sub-phase at a time: 4A, gate; 4B, gate; 4C, gate. All three sub-phases are
complete and approved; Stage 4 (`internal/kv`) is complete.

---

## 1. Starting point and non-negotiable constraints

Stage 4 builds on the approved Stage 1 simulator, the Stage 2 Raft actor, and the
Stage 3 storage engine. All three are deterministic actors driven by the
simulator's single event loop. Stage 3C and the 10,000-seed storage stress run
are complete and pushed.

The implementation must satisfy all of the following:

1. `internal/kv` imports only `raftkv/internal/sim`,
   `raftkv/internal/raft`, `raftkv/internal/storage`, and the Go standard
   library. It must never import `internal/scenarios`, `cmd/simctl`, `os`,
   `syscall`, `time`, `math/rand`, `crypto/rand`, or `net`.
2. `internal/sim` must never import `internal/raft`, `internal/storage`,
   `internal/kv`, or `internal/scenarios`. `internal/raft` and
   `internal/storage` must never import each other or `internal/kv`.
   `internal/scenarios` may import all of them.
3. No goroutines, channels, `select`, wall clocks, real timers, real
   networking, external RNG, environment reads, or real filesystem access in
   simulated code. Porcupine is used only from tests and never from a simulated
   package.
4. All randomness comes from `sim.Env` in event order. The KV state machine
   draws no randomness; scenario clients and chaos drivers draw it.
5. No map iteration may influence behavior, encoding, trace output, or state
   hashes. Every map traversal that affects output is sorted first.
6. A client response is sent only after the storage `Sync` completion for the
   Raft entry that produced the response. A crash before that completion means
   no response and no durable state-machine effect; a committed Raft entry may
   still be replayed after restart. A crash after that completion means the
   state-machine effect survives and a retry returns the durable deduplicated
   result.
7. The KV user state, per-client deduplication record, and applied index for
   each Raft entry are committed atomically in one storage batch. There is no
   window in which a user mutation is durable without its dedup record or its
   applied watermark.
8. Same seed + same binary + same config = byte-identical trace and final state.
   Stage 4 must not change the traces or state hashes of the approved `ping`,
   `raft`, or `storage` scenarios. `sim.Version` stays `1` unless a compatibility
   gate proves a change is unavoidable.
9. Every applied Raft entry is accounted for. `storage.View.AppliedIndex` is the
   durable resume point. Entries at or below it are skipped on replay; entries
   above it are applied in order.
10. Stage 4 adds no Raft snapshots, log compaction, membership changes,
    ReadIndex leases, sharding, SQL, or real networking. Those remain out of
    scope.

### 1.1 Approved surfaces Stage 4 composes

The simulator provides:

- one actor and one private flat disk namespace per `sim.NodeID`;
- FIFO disk operations with completion callbacks;
- crash/restart with visible bytes reverted to durable bytes;
- one seeded PRNG, trace, event queue, and invariant registry for the whole
  simulation;
- canonical `Snapshot()` hashing through `sim.StateHash()`.

Raft provides:

- a five-node leader election and log replication actor;
- crash-safe `raft.meta` and `raft.log` persistence;
- in-order exactly-once apply at each node through `Config.Apply`;
- client request handling with `(ClientID, Seq)` and an index-tagged
  `ClientResponse`;
- `View()` and safety invariants with injectable view sources.

Storage provides:

- a single-node WAL + LSM engine with atomic batches;
- `Batch.AppliedIndex`, `Put`/`Delete`, up to 64 ops, 256-byte keys,
  64 KiB values;
- a WAL append/sync pipeline that acknowledges only after `Sync`;
- `Config.OnDurable(Batch)`, called after WAL sync and memtable apply, before
  the storage response;
- recovery that exposes `View.AppliedIndex` and `View.KV`;
- canonical `Snapshot()` and metadata/checksum invariants.

### 1.2 What is missing and must be designed here

The approved actors have never run on one simulator node. Four problems must be
solved explicitly:

1. **Disk co-location.** Raft and storage both use a flat file namespace and
   global `Sync`. On one shared disk, a global sync by one subsystem can make
   the other subsystem's unsynced writes durable early. Stage 4 isolates sync
   with a new per-file `SyncFile` API.
2. **Tag co-location.** Raft and storage both issue disk operations with small
   integer tags. One outer node receives all completions, so tags need
   namespaces.
3. **Response timing.** Raft currently sends its "committed" client response
   immediately after `Apply`. Rule #6 requires the KV response to wait for
   storage durability. Stage 4 suppresses Raft's network responses and lets the
   KV layer own the response.
4. **Exactly-once state.** Raft can apply duplicate commands after retries and
   leadership changes. Stage 4 must make the user mutation, dedup result, and
   applied watermark one atomic storage batch.

---

## 2. Design decisions requiring approval

These are the load-bearing choices. They are part of the plan and may be changed
before approval.

1. **One simulator node per KV replica.** Each replica is one `sim.NodeID` with
   one embedded Raft actor and one embedded storage actor on the same disk.
   Files are namespaced `raft/` and `store/`. This models one server, not two
   machines.
2. **Per-file sync.** Extend `sim.Env` with
   `SyncFile(tag uint64, name string)`. `Sync` keeps its all-files behavior and
   remains the Stage 1 API. Raft and storage switch their internal sync calls to
   `SyncFile` for their own files. The trace op stays `sync`, so existing
   golden traces are expected to remain byte-identical; a compatibility test
   proves it.
3. **Queue-and-drain callbacks.** Raft's `Apply` callback only appends to a KV
   apply queue. Storage's `OnDurable` callback only appends to a KV durable
   queue. The outer KV node drains both after the sub-actor's callback returns.
   No callback re-enters Raft or storage.
4. **Storage-first boot.** A KV node starts storage recovery first. Only after
   storage is recovered, and any initial state is durable, does it start Raft.
   Raft therefore never applies an entry before the state machine is ready.
5. **Raft response suppression.** Add
   `raft.Config.SuppressClientResponses bool`, plus exported
   `Node.PendingClient(index)` and `Node.AckClient(index)`. In suppression mode
   Raft records pending client references but sends no `raft.client-resp`
   messages. The KV layer reads the pending reference at apply, builds the KV
   response, waits for storage durability, sends the response, and acknowledges
   the pending entry. Default mode is unchanged for Stage 2.
6. **Reads are serialized through the Raft log.** A `Get` is an ordinary
   `EntryCommand`. Its linearization point is its apply position in the log.
   This is the linearizable read mechanism for Stage 4. ReadIndex leases are
   deferred. Read responses also wait for the entry's storage batch to become
   durable, so no client observes state that is not yet durable.
7. **Deduplicate every applied command.** Dedup is keyed by
   `(ClientID, Seq)` and stores a command fingerprint plus the original result.
   Every applied command produces exactly one storage batch with
   `AppliedIndex = RaftIndex`. The batch contains the user mutation (first
   application only), the dedup record (first application only), and a reserved
   applied-index op. Duplicates produce only the applied-index op.
8. **A generic atomic `Batch` command is the bank primitive.** `Batch` carries
   equality conditions and an ordered `Put`/`Delete` list. Conditions are
   checked at apply time against the current KV state; all mutations apply
   atomically or none do. Bank transfers use a three-way condition (source
   balance, destination balance, ledger key absent) and three writes (debit,
   credit, ledger). This preserves conservation under concurrency and retries.
9. **Bank genesis is deterministic local initial state.** `kv.Config.InitialState`
   is written to storage before Raft starts, in chunks that fit the storage
   batch limit, and is guarded by a format/genesis marker. All five replicas
   receive the same map, so they start converged. The bank workload begins
   after genesis; conservation is checked from the first client-visible state.
10. **Raise the Raft client data cap to the log-entry limit.** Stage 2 caps
    `ClientRequest.Data` at 1024 bytes. KV commands need up to 4 KiB. Set
    `maxClientBytes = 4080` (the 16-byte `EncodeClientRequest` envelope brings
    the stored entry to exactly the 4096-byte `maxEntryBytes` cap) and enforce a
    4000-byte KV command cap. This is a capacity extension, not a protocol
    change; Stage 2 clients and traces are unaffected. Larger values remain out
    of scope.
11. **Clients retry the same logical operation with the same `(ClientID, Seq)`.**
    Retries may create duplicate Raft entries. Dedup collapses them. A logical
    operation's Porcupine interval runs from its first send to its final
    response; retries are internal and are not separate history operations.
12. **Porcupine is a test-only dependency.** The model and history adapter live
    in `_test.go` files. `internal/kv` never imports Porcupine. Porcupine's
    internal goroutines and wall-clock timeout are confined to tests and never
    touch the deterministic simulation.
13. **Convergence uses logical state hashes, not full storage snapshots.**
    Full `storage.Snapshot()` includes per-node WAL ids, table ids, phase
    counts, and flush/compaction layout, which are not expected to match across
    replicas. `kv.LogicalHash` covers sorted user key/value bytes, sorted dedup
    records, and the durable applied index, and never includes storage batch
    sequence numbers. The bank final check requires equal logical hashes and
    equal durable user-state hashes across all five nodes.

---

## 3. Package layout and ownership

```text
internal/kv/
  doc.go            # rules, lifecycle, command semantics, invariants
  state.go          # Config, Command/Op/Condition, limits, internal keys
  codec.go          # CRC32-framed request/response codecs
  node.go           # sim.Node composition, message routing, boot state machine
  env.go            # namespaced env wrappers, tag domains, SyncFile/List mapping
  raft.go           # Raft config/wiring, submit, pending/ack, Apply queue
  storage.go        # storage config/wiring, batch construction, OnDurable queue
  apply.go          # deterministic state machine: dedup, CAS, reads, no-op
  view.go           # read-only View for scenarios and invariants
  snapshot.go       # canonical Snapshot() for sim.StateHash
  invariant.go      # kv.applied, kv.pipeline, kv.dedup
  *_test.go         # unit and white-box tests

internal/scenarios/
  kv.go             # 5-node KV scenario, clients, chaos, finalizer
  kv_test.go        # determinism, golden, multi-seed, Porcupine, negative tests
  bank.go           # 5-node bank scenario, genesis, transfer clients, ledger
  bank_test.go      # conservation, ledger, convergence, golden, multi-seed
  invariant_helpers.go # custom raft/storage view sources for embedded actors

internal/sim/
  sim.go            # add SyncFile to the Env interface
  env.go            # add SyncFile
  disk.go           # per-file sync; Sync remains all-files
  static_test.go    # extend guard; add import-layering checks

internal/raft/
  state.go          # SuppressClientResponses config
  client.go         # suppression and pending/ack
  node.go, storage.go # per-file sync
  *_test.go         # suppression-mode tests

internal/storage/
  node.go           # WAL SyncFile
  flush.go          # SST and manifest SyncFile
  compact.go        # SST and manifest SyncFile
  recovery.go       # recovery rewrite/manifest SyncFile
  *_test.go         # per-file sync tests

cmd/simctl/main.go  # add kv and bank scenarios
Makefile            # sim-kv, sim-bank, stress-kv, stress-bank, golden-stage4
testdata/stage4/
  kv-seed-42.trace
  bank-seed-42.trace
README.md           # plan link, status, commands, S4 bug log
```

Import layering:

```text
sim          -> standard library only
raft         -> sim + standard library
storage      -> sim + standard library
kv           -> sim + raft + storage + standard library
scenarios    -> sim + raft + storage + kv + standard library
cmd/simctl   -> scenarios + sim + standard library
porcupine    -> tests only
```

The static guard currently walks `internal/sim`, `internal/raft`,
`internal/storage`, `internal/kv`, and `internal/scenarios`. Stage 4 extends it
with:

- a `SyncFile` fake-env conformance test in both Raft and storage test helpers;
- an import-layering test that rejects the forbidden edges above;
- `time` usage checks that continue to allow `time.Duration` in tests but not
  real-time calls in simulated code;
- a check that Porcupine is imported only from `_test.go` files.

---

## 4. Simulator extension: per-file sync and namespaced disk

### 4.1 `SyncFile`

Add to `sim.Env`:

```go
SyncFile(tag uint64, name string)
```

Semantics:

- `SyncFile(tag, "x")` issues one disk operation that copies the visible bytes
  of file `x` to durable bytes. Other files are untouched.
- If `x` does not exist, the operation succeeds and syncs nothing.
- The completion is delivered as `IOEvent{Tag: tag, Op: sim.IOSync}` exactly
  like `Sync`. Existing actor handlers do not need a new op switch.
- `Sync(tag)` keeps its current behavior: sync every visible file.
- File names are validated with the existing `validateFileName` rules.
- The trace line stays `io ... kind=sync`, so existing golden traces do not
  change merely because a subsystem switched to `SyncFile`.

Implementation points:

```go
// sim/env.go
func (e *env) SyncFile(tag uint64, name string) {
    ns := e.live()
    ns.disk.issue(e.epoch, diskOp{tag: tag, kind: IOSync, name: name})
}

// sim/disk.go, in complete(), IOSync:
if op.name == "" {
    for _, f := range d.files {
        f.durable = cloneBytes(f.visible)
    }
} else {
    if f := d.files[op.name]; f != nil {
        f.durable = cloneBytes(f.visible)
    }
}
```

Required tests:

- `TestSyncFileSyncsOnlyNamedFile`: write two files; `SyncFile` one; crash;
  only the named file survives.
- `TestSyncFileMissingFile`: no error, no durability change.
- `TestSyncStillSyncsAllFiles`: Stage 1 behavior unchanged.
- `TestSyncFileTraceOp`: completion op is still `sync`.
- Stage 2 and Stage 3 golden trace tests must pass unchanged after Raft and
  storage switch to `SyncFile`.
- Every `sim.Env` fake in the existing test helpers implements `SyncFile`;
  compile-time `var _ sim.Env = ...` assertions catch omissions.

### 4.2 Why per-file sync is required

A shared disk with only global `Sync` allows one subsystem to flush the other
subsystem's visible but not-yet-synced bytes. That converts "not durable yet"
into "durable early" and changes crash semantics. It is not a data-loss bug, but
it makes the durability proof and the deterministic crash tests depend on
cross-subsystem timing. `SyncFile` removes that coupling: Raft's `SyncFile`
cannot make a storage WAL record durable, and storage's `SyncFile` cannot make a
Raft log append durable.

### 4.3 Namespaced env wrappers

`internal/kv/env.go` defines a `subEnv` implementing `sim.Env` on behalf of one
embedded actor:

```go
type subEnv struct {
    parent  sim.Env
    domain  uint8            // tagDomainRaft or tagDomainStorage
    prefix  string           // "raft/" or "store/"
    deliver func(sim.Message) // local messages, queued by the KV node
}
```

Behaviors:

- `ID()`, `Now()`, RNG methods, `Chance`, `Intn`, `IntRange`, `Int64Range`
  delegate to the parent. Both sub-actors share the simulation's single RNG
  stream; only Raft draws from it, so determinism is unchanged.
- `Send(to, ...)`: if `to == parent.ID()`, enqueue the message into the KV
  local inbox via `deliver`. Otherwise delegate to the parent for Raft peer
  traffic. Storage is never allowed to send off-node; a storage send to a
  different node panics. The Raft wrapper panics on `raft.client-resp` while
  suppression is enabled; a response escaping Raft would bypass the KV
  durability gate.
- `After(delay, tag)` calls the parent with an encoded tag.
  `CancelTimer(id)` delegates unchanged. `TimerEvent.Tag` is decoded before the
  sub-actor sees it.
- `Read`, `Append`, `Replace`, `SyncFile` prefix the file name and encode the
  tag.
- `List` delegates to the parent. The completion is filtered by the outer node
  before dispatch (section 4.4): only lines with the wrapper's prefix are kept,
  the prefix is stripped, and the parent's sorted order is preserved.
- `Sync` panics. Production sub-actors must use `SyncFile`; the wrapper never
  performs an all-file sync. Stage 1's `Sync` remains available on the parent
  env for the `ping` scenario and direct unit tests.

Tag encoding:

```go
const (
    tagDomainRaft    uint64 = 1
    tagDomainStorage uint64 = 2
    tagDomainShift          = 62
    tagPayloadMask          = (uint64(1) << tagDomainShift) - 1
)

func encodeTag(domain uint64, tag uint64) uint64 {
    if tag > tagPayloadMask {
        panic("kv: sub-actor tag exceeds the namespace payload")
    }
    return (domain << tagDomainShift) | tag
}

func decodeTag(encoded uint64) (domain uint64, tag uint64) {
    return encoded >> tagDomainShift, encoded & tagPayloadMask
}
```

File prefixes:

- Raft: `raft.meta` -> `raft/raft.meta`, `raft.log` -> `raft/raft.log`.
- Storage: `MANIFEST` -> `store/MANIFEST`, `wal-000001.log` ->
  `store/wal-000001.log`, `sst-000001.sst` -> `store/sst-000001.sst`.

The simulator's flat namespace permits `/` in names; only tabs and newlines are
forbidden.

### 4.4 Outer node I/O dispatch

The KV node receives every `IOEvent`. It decodes the tag domain and dispatches:

```go
switch domain {
case tagDomainRaft:
    ev.Tag = tag
    kv.raftNode.HandleIO(kv.raftEnv.filterIO(ev))
case tagDomainStorage:
    ev.Tag = tag
    kv.storageNode.HandleIO(kv.storageEnv.filterIO(ev))
default:
    panic("kv: I/O completion with unknown tag domain")
}
```

`filterIO` rewrites only `IOList` completions. It parses the `name\tsize` lines,
keeps entries with the wrapper's prefix, strips the prefix, and re-encodes them
in the same sorted order. All other IO events pass through unchanged. This is
required because `List` is asynchronous: the sub-actor cannot filter its own
completion before seeing it.

After the dispatch returns, the KV node drains in this order: local inbox,
boot progress, apply queue, durable queue. The local-inbox drain loops until
empty, with a bound that panics if a callback keeps enqueueing. This is the only
place callbacks are processed.

Timer events are dispatched the same way. `subEnv.After` encodes the domain into
the timer tag; the KV node's `HandleTimer` decodes it and calls
`raftNode.HandleTimer` or `storageNode.HandleTimer` with the decoded tag. An
unknown domain, including an unencoded outer tag, panics. The KV node schedules
no timers of its own; Raft's election and heartbeat timers are the only ones.
`CancelTimer` delegates unchanged because timer IDs are global.

### 4.5 Message dispatch

KV message kinds:

- `kv.request` and `kv.response` are the external protocol.
- Raft internal kinds (`raft.vote-req`, `raft.vote-resp`,
  `raft.append-req`, `raft.append-resp`, `raft.client-req`,
  `raft.client-resp`) go to the embedded Raft actor.
- `storage.request` is local-only and is delivered to the embedded storage
  actor. `storage.response` returns to the outer KV node and is consumed there;
  it is not routed back into storage. The durable signal is `OnDurable`, not
  the response message. A `ResponseError` for a KV batch is an internal
  invariant violation and panics with the storage error text; validated KV
  batches must never be rejected. A successful write response is ignored.

If Raft has not started yet, Raft peer messages are appended to a bounded
`preRaftInbox` (cap 1024) and delivered in arrival order when Raft starts;
exceeding the cap panics rather than dropping a message. A storage message
before storage is ready is delivered to storage; storage queues it during
recovery. External `kv.request` before the node is ready gets a `Retry`
response; the client backs off and retries.

---

## 5. KV node architecture

### 5.1 Lifecycle

```text
Start
  -> storage recovering
  -> storage recovered
  -> write/validate initial state (genesis) if needed
  -> genesis durable
  -> load recovered KV and dedup state
  -> start Raft
  -> Raft recovering
  -> Raft ready
  -> serving
```

A crash returns the node to `Start` with only durable disk bytes. In-memory
queues, pending client references, response predictions, and the logical state
are discarded. The next incarnation reconstructs them from storage and Raft.

`Start()`:

1. Build `subEnv` wrappers and the embedded actors in the factory, before the
   simulator calls `Start`.
2. Call `storageNode.Start()`.
3. Do not call `raftNode.Start()` yet.

`HandleIO` after storage dispatch:

- If storage was recovering and is now not recovering, enter `genesis`.
- If genesis is active, submit the next chunk. Each chunk is a storage write
  request with `AppliedIndex = 0`. On its durable completion, submit the next.
  After the final chunk is durable, load the recovered state and call
  `raftNode.Start()`.
- If Raft is active, dispatch the completion to Raft as described above.

`genesis` batches:

- `\x00kv/format` -> two-byte format version. It is written in the first
  genesis batch, together with the first sorted `InitialState` chunk.
- Sorted `InitialState` entries in chunks of at most 50 puts. All values are
  copied and validated before boot.
- `\x00kv/genesis` -> canonical hash of the initial state and key count. It is
  written in the final batch, together with the last user chunk. If there is
  only one user chunk, that batch carries both the format and genesis markers.
- If `InitialState` is empty, one marker-only batch writes `\x00kv/format` and
  `\x00kv/genesis`.
- A crash after the first batch but before the final batch leaves the format
  marker, some user keys, and no complete genesis marker. On restart the node
  re-runs genesis from the beginning; every write is idempotent.
- Genesis writes are idempotent: the same key/value pairs are rewritten.
- If the recovered disk has a valid format and genesis marker, genesis is
  skipped. The marker's recorded key count and state hash are compared with a
  freshly computed hash of `Config.InitialState`; a mismatch is a deterministic
  configuration or corruption panic. The marker describes the genesis snapshot,
  not the current user state, so current user keys are not compared with
  `InitialState` after Raft has applied commands. If `\x00kv/applied` is
  absent/zero and no dedup keys exist, KV additionally verifies that the
  recovered user keys exactly match `InitialState`.
- If the format marker exists but the genesis marker is missing, genesis is
  re-run, provided `\x00kv/applied` is absent/zero and no dedup keys exist. A
  nonzero applied index or a dedup key without a genesis marker is corruption
  and panics.
- If the genesis marker exists without a format marker, the node panics.
- If the disk has user keys but no format marker, the node panics; that is
  foreign or corrupt state.

Initial state limits:

```go
const (
    MaxInitialStateKeys = 1024
    MaxInitialStateBytes = 1 << 20
)
```

### 5.2 Node fields

```go
type Node struct {
    env sim.Env
    cfg Config
    id  sim.NodeID

    raftEnv    *subEnv
    storageEnv *subEnv
    raftNode    *raft.Node
    storageNode *storage.Node

    storageReady bool
    genesisDone  bool
    raftReady    bool

    genesisQueue   [][]storage.Op
    preRaftInbox   []sim.Message
    localStorageInbox []sim.Message

    applyQueue   []raft.Entry
    durableQueue []storage.Batch

    userKV map[string][]byte
    dedup  map[dedupKey]dedupRecord

    durableIndex uint64 // storage.View.AppliedIndex resume point

    pendingResponses map[uint64]kvResponse // Raft index -> response to send
    appliedLog       []AppliedCommand      // when TrackApplied is true

    incarnation uint64
}
```

Nothing in this struct is shared across goroutines; all callbacks run on the
simulator goroutine. `AppliedCommand` is:

```go
type AppliedCommand struct {
    Index     uint64
    Term      uint64
    Duplicate bool
    Request   Request
    Response  Response
}
```

It is recorded only when `TrackApplied` is true, and is used by the dedup and
bank invariants. No-op entries are recorded with a zero `Request`.

### 5.3 Config

```go
type Config struct {
    ID   sim.NodeID
    Peers []sim.NodeID

    HeartbeatInterval  sim.Tick
    ElectionTimeoutMin sim.Tick
    ElectionTimeoutMax sim.Tick
    MaxAppendEntries   int

    StorageFlushEntries        int
    StorageFlushBytes          int
    StorageWALSegmentBytes     int
    StorageCompactionThreshold int

    InitialState map[string][]byte
    ObserveApply    func(raft.Entry)
    ObserveResponse func(Response, storage.View)
    TrackApplied    bool
}
```

`ObserveApply` is called for every applied entry, including replay.
`ObserveResponse` is called immediately before a `kv.response` is sent and is
used by Rule #7 tests and failure reporting; it must not mutate KV state.

Validation:

- `ID != 0`; peers sorted, unique, non-zero, excluding `ID`.
- Every request `ClientID` is 1..65535. Raft encodes client IDs as `uint16`,
  and the KV dedup key reserves two bytes for the client ID.
- Raft timeouts satisfy Stage 2 constraints.
- Storage thresholds are positive or left zero for storage defaults.
- Initial state keys are 1..256 bytes, values <= 3500 bytes, total keys <=
  1024, total bytes <= 1 MiB, no key begins with `0x00`.
- `InitialState` is copied and sorted at factory construction. The factory
  closure must not capture mutable caller maps.

### 5.4 View and Snapshot

`View` is read-only and must not mutate state or consume RNG:

```go
type View struct {
    ID          sim.NodeID
    Incarnation uint64

    StorageReady bool
    GenesisDone  bool
    RaftReady    bool

    DurableIndex uint64 // storage.View.AppliedIndex
    BootDurableIndex uint64 // storage watermark when this incarnation booted
    CaughtUp     bool   // Raft.LastApplied >= BootDurableIndex
    RaftApplied  uint64 // raft.View.LastApplied
    RaftCommit   uint64 // raft.View.CommitIndex

    QueuedApplies      int
    PendingResponses   int
    InflightBatches    int
    LocalInboxDepth    int
    PreRaftInboxDepth  int

    UserKV    map[string][]byte
    Dedup     map[ClientSeq]DedupRecord
    AppliedLog []AppliedCommand // read-only; populated when TrackApplied
    LogicalHash uint64

    StorageApplied uint64
    StorageBusy    bool
    StoragePhase   storage.Phase

    Raft raft.View
}

func (n *Node) RaftView() (raft.View, bool)
func (n *Node) StorageView() storage.View
```

`RaftView` returns false when Raft has not started. `StorageView` always
returns the embedded storage view. Both are read-only and consume no RNG.

`BootDurableIndex` is the storage `AppliedIndex` loaded when this incarnation
entered the serving state. `CaughtUp` becomes true once
`raft.View.LastApplied >= BootDurableIndex`; it stays true for the rest of the
incarnation and is reset on restart. Before `CaughtUp`, Raft is still replaying
its durable log over the already-recovered storage state, so storage may be
ahead of `Raft.LastApplied`. After `CaughtUp`, storage may only lag.

`Snapshot()` is canonical and sorted:

```text
K4SN | version | id | incarnation
flags: storage-ready, genesis-done, raft-ready, caught-up
durable-index | boot-durable-index | raft-applied | raft-commit
user KV: count, then sorted key/value lengths and bytes
dedup: count, then sorted client/seq/fingerprint/status/found/value
pending responses: count, then sorted index/client/seq/status/found/value
applied log: count, then index/term/duplicate/client/seq/status/found/value in order
apply queue: count, then index/term/kind/data hash in order
durable queue: count, then applied-index/op-count in order
pre-Raft inbox and local inbox: count, then kind/from/payload in order
genesis queue: remaining chunk count and op hashes
length-prefixed raft.Snapshot()
length-prefixed storage.Snapshot()
```

The outer `sim.StateHash()` already hashes the shared disk bytes, so including
both subsystem snapshots is redundant but useful for deterministic replay of
in-memory queues that have not reached disk.

`LogicalHash` is an FNV-1a 64 hash over a canonical encoding: magic `K4LH`,
format version, `durableIndex`, user-key count and sorted key/value pairs, and
dedup count and sorted `(client, seq, fingerprint, status, found, value)`
records. It uses the durable watermark but may be computed from the current
in-memory maps; at finalization the maps and watermark are fully durable, so
the hash is the convergence contract.

---

## 6. Raft embedding changes

### 6.1 Config and API additions

Add to `raft.Config`:

```go
// SuppressClientResponses disables all raft.client-resp sends. The embedder
// must inspect PendingClient at apply time and call AckClient after the
// durable response is sent. Default false preserves Stage 2 behavior.
SuppressClientResponses bool
```

Add to `raft.Node`:

```go
// PendingClient reports the client reference recorded for a leader-proposed
// entry. It is valid after the entry is applied and before AckClient.
func (n *Node) PendingClient(index uint64) (sim.NodeID, uint64, bool)

// AckClient removes the pending reference for an applied entry. It is
// idempotent and must be called after the embedder has responded.
func (n *Node) AckClient(index uint64)
```

Behavior changes, gated by the flag:

- Non-leader `handleClientRequest`: if suppression is on, do not send the
  rejection response.
- `actionLeaderClientAppend`: if suppression is on, do not send the "accepted"
  response; still record `pendingClients[index]`.
- `apply()`: if suppression is on, do not send the "committed" response and do
  not delete `pendingClients[index]`. The KV layer acks it.
- Default mode: byte-for-byte Stage 2 behavior.
- `Snapshot()` and `View()` include pending clients deterministically; no map
  iteration without sorting.

### 6.2 Why not change Raft's response payload

The KV response needs a found/value/status payload. Extending
`raft.ClientResponse` would change the approved Stage 2 wire format and couple
Raft to KV semantics. Suppression lets the KV layer own its response codec and
keeps Raft's client protocol exactly as approved.

### 6.3 KV submission path

When a `kv.request` arrives at a KV node:

1. Decode and validate it. The outer message's `From` must equal the request's
   `ClientID`; a mismatch is an internal protocol violation and panics. The
   client ID must also differ from every KV replica ID, so a response can never
   be routed into a server's local inbox.
2. If Raft is not ready, respond `Retry`.
3. If `raft.View().Role != raft.Leader`, respond `NotLeader` with the latest
   `LeaderID`/`Term` hint. No state change.
4. Otherwise synthesize a Raft client message and deliver it directly to the
   embedded Raft actor:

```go
msg := sim.Message{
    From: req.ClientID,
    To:   kv.id,
    Kind: raft.KindClientRequest,
    Payload: raft.EncodeClientRequest(raft.ClientRequest{
        ClientID: req.ClientID,
        Seq:      req.Seq,
        Data:     originalKVRequestPayload,
    }),
}
kv.raftNode.HandleMessage(msg)
kv.drainApply()
kv.drainDurable()
```

The direct delivery bypasses the simulated network for the local KV-to-Raft
hand-off. Raft still validates `msg.From == req.ClientID`, `ClientID != 0`,
`Seq != 0`, and the data cap. KV validates the payload before this point, so a
malformed request never reaches Raft. On the leader, Raft appends
`EncodeClientRequest(req)` (a 16-byte envelope plus the KV command payload) as
the log entry's `Data`. At apply time the KV layer decodes that envelope first,
then decodes the KV command from `envelope.Data`.

### 6.4 Client data cap

Stage 2 has:

```go
maxEntryBytes = 4096
maxClientBytes = 1024
```

Stage 4 sets:

```go
maxClientBytes = 4080 // maxEntryBytes - EncodeClientRequest overhead
```

KV validates `len(commandPayload) <= 4000`. This is a capacity extension; the
encoding and validation rules are unchanged. Boundary tests cover:
4080 accepted by Raft, 4081 rejected; 4000 accepted by KV, 4001 rejected;
oversized log entry still rejected by `appendLocal`.

### 6.5 Pending/ack tests

- `TestRaftSuppressedClientSendsNoResponses`: accepted and committed responses
  are absent; pending remains after apply.
- `TestRaftPendingClientAndAck`: pending is visible at apply; ack removes it;
  ack is idempotent.
- `TestRaftSuppressionStepDownClearsPending`: a leadership change clears pending
  references; no response is sent.
- `TestRaftDefaultClientBehaviorUnchanged`: every Stage 2 client test passes
  with the flag false.
- `TestRaftSuppressionSnapshotDeterministic`: pending entries are encoded in
  sorted index order.

---

## 7. KV commands and wire format

### 7.1 Types

```go
type RequestKind uint8

const (
    RequestGet   RequestKind = 1
    RequestBatch RequestKind = 2
)

type Condition struct {
    Key   []byte
    Found bool
    Value []byte // empty and ignored when Found is false
}

type OpKind uint8

const (
    OpPut    OpKind = 1
    OpDelete OpKind = 2
)

type Op struct {
    Kind  OpKind
    Key   []byte
    Value []byte
}

type Request struct {
    Kind       RequestKind
    ClientID   sim.NodeID
    Seq        uint64
    Key        []byte        // Get
    Conditions []Condition   // Batch
    Ops        []Op          // Batch
}

type Status uint8

const (
    StatusOK        Status = 1
    StatusAborted   Status = 2
    StatusNotLeader Status = 3
    StatusRetry     Status = 4
    StatusError     Status = 5
)

type Response struct {
    Kind         RequestKind
    Status       Status
    ClientID     sim.NodeID
    Seq          uint64
    Term         uint64
    LeaderID     sim.NodeID
    AppliedIndex uint64
    Found        bool
    Value        []byte
    Err          string
}
```

### 7.2 Codec

- Request magic `K4RQ`, response magic `K4RS`, format version `1`.
- Multi-byte integers are big-endian.
- The request body is the canonical command bytes. It is CRC32-framed with the
  same IEEE polynomial used by Raft/storage.
- The command payload `P` is exactly what KV puts in `ClientRequest.Data`. Raft
  stores `EncodeClientRequest(ClientRequest{ClientID, Seq, Data: P})` as the log
  entry's `Data`; the apply path decodes that envelope and then decodes `P`.
- Decoders reject truncated, trailing, bad-CRC, unknown-kind, and oversized
  payloads with errors. They never panic on untrusted bytes. The Raft client
  envelope decoder is the existing Stage 2 `decodeClientRequest`.
- Panics are reserved for internal invariant violations: an entry whose Raft
  envelope has a zero client/sequence, or whose envelope `Data` decodes to a KV
  command with a different embedded `(ClientID, Seq)`, unknown kind, or
  inconsistent CRC frame.

### 7.3 Limits and validation

```go
const (
    KVFormatVersion     = 1
    MaxCommandBytes     = 4000
    MaxKeyBytes         = 256
    MaxValueBytes       = 3500
    MaxBatchOps         = 60
    MaxConditions       = 60
    MaxErrorBytes       = 512
    MaxInitialStateKeys = 1024
    MaxClientID         = 65535
)
```

Validation rules:

- `ClientID` is 1..65535, `Seq != 0`.
- `Get`: exactly one key, 1..256 bytes; no conditions or ops.
- `Batch`: key empty; 1..60 ops; 0..60 conditions; at least one op.
- Every user key is 1..256 bytes and must not begin with byte `0x00`.
  `0x00` is reserved for internal KV keys.
- Condition keys are unique within a batch. `Found=false` requires an empty
  value.
- Op values are <= 3500 bytes; delete ops carry no value.
- Total encoded command <= 4000 bytes.
- A batch may touch the same key more than once; operations apply in order.
- Internal keys in conditions or ops are rejected.

### 7.4 Internal keys

All internal keys begin with `0x00`:

```text
\x00kv/format                 -> u16 format version
\x00kv/genesis                -> u16 version, u32 key count, u64 state hash
\x00kv/applied                -> u64 Raft index
\x00kv/dedup/<u16><u64>       -> dedup record
```

The dedup key is 20 bytes: a 10-byte prefix plus a 2-byte client ID and an
8-byte sequence. Keys are compared as raw bytes; the encoding is fixed-width so
sorting is deterministic.

Dedup record layout:

```text
0     version (1)
1     status (OK or Aborted)
2     flags (bit 0 = found)
3     reserved (0)
4..11 fingerprint (FNV-1a 64 of the canonical command payload)
12..15 value length
16..  value bytes
```

No nested CRC is needed because the storage WAL record already carries a CRC
over the entire batch. The version byte makes format changes explicit.

### 7.5 Apply result semantics

- `Get` on a missing key: `StatusOK`, `Found=false`, empty value.
- `Get` on a live empty value: `StatusOK`, `Found=true`, empty value.
- `Batch` with all conditions true: `StatusOK`; all conditions are evaluated
  against the state before any op is applied, then all ops apply in order.
- `Batch` with any condition false: `StatusAborted`; no user mutation.
- A duplicate `(ClientID, Seq)` with the same fingerprint returns the stored
  result and fingerprint validation succeeds.
- A duplicate `(ClientID, Seq)` with a different fingerprint is a protocol
  violation and panics with a deterministic message. The trusted scenario
  clients never do this; the negative test exercises it directly.

### 7.6 Storage batch construction

For every applied Raft entry `i`:

| Entry | First application | Duplicate |
|------|-------------------|-----------|
| No-op | `[\x00kv/applied = i]` | n/a |
| Get | dedup put + `applied` | `[applied]` |
| Batch OK | user ops + dedup put + `applied` | `[applied]` |
| Batch Aborted | dedup put + `applied` | `[applied]` |

`Batch.AppliedIndex = i` in all cases. The applied op is
`Put(\x00kv/applied, u64(i))`. The dedup put key is
`\x00kv/dedup/<client><seq>` and its value is the dedup record above. User ops
are exactly the batch's puts/deletes, in order.

Op-count bound:

- `MaxBatchOps = 60`
- +1 dedup put
- +1 applied put
- = 62 <= storage's 64-op limit.

`InitialState` genesis batches use `AppliedIndex = 0` and at most 50 user puts.
The first batch adds the format marker and the final batch adds the genesis
marker, so both stay under 64 ops.

### 7.7 Examples

Simple put:

```text
Request{Kind: Batch, ClientID: 6, Seq: 41,
        Ops: [Put("k07", "v41")]}
```

Read:

```text
Request{Kind: Get, ClientID: 6, Seq: 42, Key: "k07"}
```

Bank transfer (optimistic CAS):

```text
Request{Kind: Batch, ClientID: 7, Seq: 88,
  Conditions: [
    {Key: "acct/017", Found: true, Value: u64(1000)},
    {Key: "acct/042", Found: true, Value: u64(1000)},
    {Key: "ledger/0007/00000000000000000088", Found: false},
  ],
  Ops: [
    Put("acct/017", u64(900)),
    Put("acct/042", u64(1100)),
    Put("ledger/0007/00000000000000000088",
        transferRecord{version:1, from:17, to:42, amount:100,
                       client:7, seq:88}),
  ]}
```

If either balance changed before this entry applies, the batch aborts and the
client re-reads with a new sequence. If the same `(7, 88)` is retried after a
lost response, dedup returns the stored OK/Aborted result without reapplying.

---

## 8. Apply and durability pipeline

### 8.1 Apply queue

Raft's `Apply` callback runs inside Raft's event handling. It must not start
storage work directly. It does only this:

```go
Apply: func(e raft.Entry) {
    if kv.cfg.ObserveApply != nil {
        kv.cfg.ObserveApply(cloneEntry(e))
    }
    kv.applyQueue = append(kv.applyQueue, cloneEntry(e))
}
```

After `raftNode.HandleMessage`, `HandleTimer`, or `HandleIO` returns, KV calls
`drainApply()`.

### 8.2 `drainApply`

For each queued entry in index order:

1. If `entry.Index <= durableIndex`, skip it. This is recovery replay of an
   entry already durable in storage.
2. Validate contiguity: the first entry above `durableIndex` must be
   `durableIndex+1`; the queue must be contiguous. A gap is a panic.
3. For a no-op, build the applied-only batch.
4. For a command, decode the Raft client envelope from `entry.Data` with the
   existing Stage 2 decoder. Then decode the KV request from `envelope.Data`.
   - Validate that the KV request's embedded `(ClientID, Seq)` equals the
     envelope's `(ClientID, Seq)`; both must be non-zero, within the client-ID
     cap, and `ClientID` must not equal a KV replica ID.
   - Compute the fingerprint over the canonical KV command payload
     `envelope.Data` (not the envelope). Look up the dedup key using the
     envelope's `(ClientID, Seq)`.
   - On a fingerprint mismatch, panic.
   - On a duplicate, reuse the cached result and emit only the applied op.
   - On a first application, evaluate conditions, apply mutations to `userKV`
     in order, compute the result, insert the dedup record, and emit the user
     ops + dedup + applied ops.
5. Record `pendingResponses[entry.Index]` if
   `raftNode.PendingClient(entry.Index)` reports a client. The pending client
   must match the envelope's `(ClientID, Seq)`; a mismatch is a panic. Copy the
   client ID and sequence into the response so later leadership changes cannot
   cancel an already-committed reply.
6. Submit one `storage.Request` write with `RequestID = entry.Index`,
   `AppliedIndex = entry.Index`, and the constructed ops. Delivery is direct:
   synthesize a `storage.KindRequest` message from `kv.id` to `kv.id` and call
   `storageNode.HandleMessage`.
7. If `TrackApplied`, append an `AppliedCommand` record for invariants.

The storage node queues writes FIFO while busy. KV does not need to wait for the
storage response; `OnDurable` is the commit signal.

### 8.3 `OnDurable` queue

Storage's callback is restricted:

```go
OnDurable: func(b storage.Batch) {
    kv.durableQueue = append(kv.durableQueue, cloneBatch(b))
}
```

It performs no I/O, no Raft calls, and no response sends. After
`storageNode.HandleIO` returns, KV calls `drainDurable()`.

### 8.4 `drainDurable`

For each durable batch in completion order:

1. If `batch.AppliedIndex == 0`, it is a genesis batch; advance genesis state
   and continue.
2. Verify `batch.AppliedIndex > durableIndex`; otherwise panic (duplicate or
   regressing durable completion).
3. Set `durableIndex = batch.AppliedIndex`.
4. Verify the batch contains the applied op and that its value equals the index.
5. If `pendingResponses[index]` exists:
   - Look up the current Raft view for `Term` and `LeaderID`.
   - Fill `AppliedIndex = index`.
   - Call `ObserveResponse(resp, storageView)` when configured. The test hook
     asserts that storage is not recovering and
     `storageView.AppliedIndex >= index` before the response leaves the node.
   - Send `kv.response` to the client through the real network.
   - Call `raftNode.AckClient(index)`.
   - Delete the pending response.
6. If the pending response does not exist, the entry was applied on a follower
   or was a no-op; just advance the watermark.

### 8.5 Response ordering and Rule #7

A response is sent only in step 8.4, after storage's WAL `Sync` completion and
memtable apply. The batch that carries the response's entry also carries the
dedup record and user mutation. Therefore:

- If a crash occurs before the batch's sync completes, no response is sent.
  The batch is lost, storage recovers the previous applied index, Raft replays
  the entry above that index, and the client's retry eventually completes it.
- If a crash occurs after the sync completes but before the response reaches
  the client, the batch survives. On retry, Raft proposes a new entry; dedup
  finds the durable `(ClientID, Seq)` record and returns the stored result
  without mutating again.
- If the response is sent and the client receives it, the effect is durable. A
  crash of any replica cannot remove a committed entry that is part of the KV
  state; a majority has it in the Raft log, and storage has it on the replica
  that replied or will recover it through replay.

The same rule applies to reads: a read's result is computed at its apply
position, but its response also waits for that entry's applied-only batch to
sync. Every earlier entry's batch was already synced by its own WAL
append/sync step, and syncing entry `i`'s segment also covers any earlier
appends in that segment, so the read cannot observe a state that is not
durable.

### 8.6 Recovery and resume

On restart:

1. Storage recovers and exposes `View.AppliedIndex = N`, plus the user KV and
   dedup records from genesis and batches `1..N`.
2. KV loads `userKV` from user keys and `dedup` from internal keys, validates
   format/genesis, and sets `durableIndex = N`.
3. KV starts Raft. Raft recovers its durable log and sets `commitIndex = 0`,
   `lastApplied = 0`, per Stage 2.
4. Raft re-elects a leader, commits a no-op, and replays log entries from index
   1 as they commit.
5. KV's apply queue skips entries `<= N` and submits batches for entries
   `N+1...` in order.
6. Responses for replayed entries are not sent unless Raft's pending map has a
   client reference. After a restart the map is empty, so replay is state-only.
   The client retries and gets the durable dedup result.

Invariant: once `CaughtUp` is true,
`storage.View.AppliedIndex <= raft.View.LastApplied`; storage can lag Raft while
batches are queued but never lead it. Before `CaughtUp`, storage stays at
`BootDurableIndex` while Raft replays `1..BootDurableIndex`, so the comparison
is not enforced.

### 8.7 Crash windows

| Crash point | Durable outcome | Client outcome |
|-------------|-----------------|----------------|
| Before Raft append sync | Entry may be absent | No response; retry |
| After Raft append sync, before commit | Entry may be committed later or overwritten | No response; retry |
| After commit/apply, before storage append | KV state not durable | No response; replay + retry |
| After storage append, before sync | Storage visible bytes lost | No response; replay + retry |
| After storage sync, before response send | Batch durable, dedup durable | Retry gets cached result |
| After response send, before client receive | Batch durable | Message may drop; retry gets cached result |
| After client receive | Effect durable | Normal completion |

Every row is covered by a focused unit test and by chaos seeds.

---

## 9. Linearizable reads and client sessions

### 9.1 Log-serialized reads

A `Get` is appended as `EntryCommand`, replicated, committed, and applied in log
order. Its linearization point is its apply position. Therefore:

- A read sees every entry applied before it and no entry applied after it.
- Two reads have a total order consistent with the log.
- A read concurrent with a write is ordered either before or after the write by
  the log, which is a legal linearization.
- The response waits for the read's applied-only batch to sync, so the read
  cannot return a value that depends on an undurable earlier write.

This is intentionally simpler than ReadIndex/leases. It costs one log entry per
read and one storage sync per applied index (including reads), but it is easy to
verify with Porcupine and matches the project's "make the hard part explicit"
approach. ReadIndex is listed as future work.

### 9.2 Client operation state

Each scenario client has at most one logical operation outstanding:

```go
type logicalOp struct {
    seq      uint64
    callTick sim.Tick
    payload  []byte
    attempts int
    target   sim.NodeID
    timer    sim.TimerID
}
```

- On a new operation, assign `seq++`, encode the command once, store `payload`,
  set `callTick = now`, and send.
- On a retry, resend the identical `payload` with the same `(ClientID, Seq)`.
- On `NotLeader`/`Retry`, update the leader hint if present, schedule a retry.
- On `OK`/`Aborted`, record the Porcupine operation, clear the pending op, and
  schedule the next operation after a short delay.
- On `StatusError`, fail the test. A validated scenario client must never
  produce a request that the server rejects as malformed or internal.
- Ignore responses whose `(ClientID, Seq)` does not match the pending op.

The client never reuses a sequence number for a different command. If a CAS
aborts, the retry is a new logical operation with a new sequence; the bank layer
re-reads and builds a new command.

### 9.3 Retry policy

- Initial target: last known leader, else a deterministic random server.
- Retry interval: 10–20 simulated ticks, with a small deterministic jitter from
  `env.IntRange`.
- Every outstanding operation also has a response timeout of 20–40 ticks. If no
  definitive response arrives, resend the identical payload with the same
  `(ClientID, Seq)`. This covers dropped requests, suppressed Raft responses
  after a step-down, and responses lost in a partition.
- Each outstanding operation has at most one live retry timer. Cancel the
  previous timer when it fires and when a definitive response arrives; a stale
  timer event is ignored by ID.
- On `NotLeader`, target the returned leader if non-zero; otherwise randomize.
- On `Retry`, randomize or retry the same target.
- No client-side timeout based on wall clock; retries are timer-driven.
- Clients are never crashed; only KV replicas crash. Their in-memory history
  and sequence counters survive partitions and server restarts.

### 9.4 History recording

For each completed logical operation, the client records:

```go
porcupine.Operation{
    ClientId: clientIndex,
    Input:    kv.Request,   // canonical command
    Call:     int64(callTick),
    Output:   kv.Response,  // status/found/value only
    Return:   int64(now),
}
```

- `Call <= Return` always; network and disk latency are at least one tick.
- Only completed operations enter the history.
- At finalization, every client must have no pending logical operation. If one
  is stuck after healing, the scenario fails as a liveness bug rather than
  silently dropping an operation whose effect may be visible.
- Retries and internal duplicate applies do not create separate history
  operations. The logical operation's interval spans them.

---

## 10. Scenarios

### 10.1 KV scenario (`-scenario kv`)

Constants:

```go
const (
    KVScenario     = "kv"
    KVNodeCount    = 5
    KVClientCount  = 3
    KVKeyCount     = 16

    KVChaosStart   = sim.Tick(40)
    KVChaosEnd     = sim.Tick(240)
    KVClientStop   = sim.Tick(380)
    KVFinalize     = sim.Tick(420)
    KVFinalCheck   = sim.Tick(480)
    DefaultKVEnd   = sim.Tick(500)
)
```

Topology:

- KV node IDs `1..5`, sorted.
- Client IDs `6..8`.
- Keys `k00`..`k15`.
- Initial state empty.
- Storage config: `FlushEntries=8`, `FlushBytes=1024`, `WALSegmentBytes=2048`,
  `CompactionThreshold=3`. The thresholds are large enough for a replica that
  restarted during chaos to drain its apply backlog before the tick-480 check,
  while still exercising flush, compaction, and Rule #7 crash windows.
- Network defaults: latency 1–4, no drops until chaos.
- Disk latency 1.

Workload per client, one outstanding operation at a time, interval 8–20 ticks:

- 40% `Batch` with one `Put` of a deterministic 4–24 byte value.
- 25% `Get`.
- 20% `Batch` with one `Delete`.
- 15% `Batch` with two puts or a create-if-absent condition, to exercise
  multi-key atomicity and aborts.

Chaos driver from tick 40 to 240, one action every 20–50 ticks:

- crash a random live KV node (never more than two down at once, and never
  combine a crash with a partition that leaves fewer than three connected
  replicas);
- restart a random down KV node;
- isolate a random live node;
- partition `{1,2}` vs `{3,4,5}` or another deterministic split;
- heal all;
- set drop permille to 50–250;
- set latency to 1–8;
- restore drop/latency.

The driver checks each node's `View` before a crash and increases the crash
probability when storage is in WAL append/sync, flush, compaction, manifest, or
recovery, or when Raft is busy persisting/applying. This biases seeds toward the
Rule #7 windows without making the schedule depend on the run target.

Finalization:

- Tick 420: heal all, drop 0, latency 1–3, restart every down KV node.
- Tick 480: require all five up, one leader, all nodes caught up, no recovering
  storage, no busy pipelines, no queued applies/responses, and equal logical
  hashes.
- Clients stop issuing new operations at 380; any outstanding operation keeps
  retrying the identical payload until it gets a definitive response. Every
  client must be idle by 480.

### 10.2 Bank scenario (`-scenario bank`)

Constants:

```go
const (
    BankScenario       = "bank"
    BankNodeCount      = 5
    BankClientCount    = 4
    BankAccountCount   = 100
    BankInitialBalance = 1000
    BankTotal          = 100000

    BankChaosStart     = sim.Tick(120)
    BankChaosEnd       = sim.Tick(350)
    BankClientStop     = sim.Tick(450)
    BankFinalize       = sim.Tick(500)
    BankFinalCheck     = sim.Tick(600)
    DefaultBankEnd     = sim.Tick(650)
)
```

Topology:

- KV node IDs `1..5`, client IDs `6..9`.
- Account keys `acct/000`..`acct/099`.
- Account values are 8-byte big-endian unsigned integers. Zero is allowed;
  balances must never exceed `BankTotal`, and the CAS conditions prevent
  underflow.
- `InitialState` contains all 100 accounts at 1000 each. KV genesis writes them
  before Raft starts; every replica starts with the same map and a genesis
  marker.
- Ledger keys are `ledger/<4-digit client>/<20-digit seq>`, for example
  `ledger/0007/00000000000000000088`. The fixed-width ASCII form sorts
  deterministically and is easy to inspect in traces.
- Ledger values are 23 bytes: version `u8`, from `u16`, to `u16`, amount `u64`,
  client `u16`, seq `u64`, all big-endian. The storage WAL CRC protects the
  bytes.
- Network defaults match the KV scenario. Storage config is
  `FlushEntries=16`, `FlushBytes=2048`, `WALSegmentBytes=4096`,
  `CompactionThreshold=4`; the higher thresholds keep a forced-crash replica
  catching up inside the 100-tick final window even with three-key transfer
  batches.

Transfer algorithm for one logical transfer attempt:

1. Pick distinct `from`, `to`. Half of the attempts draw from a 10-account hot
   set (`acct/000`..`acct/009`) to force CAS contention; the other half draw
   uniformly from all 100 accounts. Pick an amount:
   - 90% of attempts: amount in `1..250`.
   - 10% of attempts: amount in `500..1500` to force insufficient-funds cases.
2. `Get(from)`; decode balance.
3. If `balance < amount`, record an insufficient attempt, release the logical
   transfer, and schedule another after a short delay. No KV write is sent.
4. `Get(to)`; decode balance.
5. Submit a `Batch` with:
   - `from` condition: found, value equals the read balance;
   - `to` condition: found, value equals the read balance;
   - ledger key condition: absent;
   - ops: `Put(from, from-amount)`, `Put(to, to+amount)`,
     `Put(ledgerKey, transferRecord)`.
6. On `OK`, record a successful transfer with its ledger key and amount. The
   `bank.ledger` invariant verifies the ledger entry and replay at finalization.
7. On `Aborted`, re-read with new sequences and retry, up to a bounded attempt
   count (e.g., 8), then choose another pair.
8. On a lost response or `NotLeader`/`Retry`, resend the identical payload with
   the same sequence until a definitive `OK`/`Aborted` arrives.

Because a CAS batch is atomic and all conditions are checked at apply time,
conservation is exact: every successful transfer subtracts and adds the same
amount in one Raft entry, and the ledger write is in the same batch. A duplicate
transfer with the same sequence returns the cached result and does not write the
ledger again.

Chaos from 120 to 350:

- crash/restart, isolate, partition 2/3, drops, delays, heal;
- crash nodes while transfers are applying and while storage is syncing;
- crash the current leader in the middle of a transfer to force retries to a
  new leader;
- leave at least three replicas up and a connected majority so the cluster can
  make progress between actions (at most two crashed, and no partition that
  leaves fewer than three connected).

Finalization:

- Tick 500: heal all, drop 0, latency 1–3, restart every down KV node.
- Tick 600: require all five up, one leader, all nodes caught up, all storage
  pipelines idle, no pending client operations, exact conservation, no
  underflowed or out-of-range balances, ledger replay matching every node, and
  equal logical hashes.
- The bank invariant is armed as soon as a node's genesis is complete. Before
  that, the node is not client-visible and the invariant skips it.
- Clients stop issuing new transfers at 450; any outstanding Get, Batch, or
  retry keeps running until it gets a definitive response. Every client must be
  idle by 600.

### 10.3 Coverage assertions

The scenarios maintain a deterministic `progress` struct with counters for:

- crashes, restarts, partitions, isolations, drop changes, latency changes;
- writes, reads, deletes, multi-op batches, CAS aborts;
- retries, not-leader responses, retry responses;
- duplicate applies caught by dedup;
- successful transfers, insufficient-funds attempts;
- storage phases observed while a crash was scheduled;
- Raft roles/terms and apply progress.

Coverage tests run a fixed seed set (default 50) and require every category to be
non-zero at least once. This proves the chaos is reaching the intended code
paths, not just repeatedly crashing idle nodes.

---

## 11. Invariants

### 11.1 Reused Raft invariants

Register on the five KV node IDs with a custom source:

```go
func kvRaftView(s *sim.Sim, id sim.NodeID) (raft.View, bool) {
    node, up := s.Node(id)
    if !up {
        return raft.View{}, false
    }
    v, ok := node.(interface{ RaftView() (raft.View, bool) })
    if !ok {
        panic(fmt.Sprintf("kv: node %d has no RaftView", id))
    }
    return v.RaftView()
}
```

- `raft.NewElectionSafetyWithSource(ids, kvRaftView)`
- `raft.NewLogMatchingWithSource(ids, kvRaftView)`
- `raft.NewStateMachineSafetyWithSource(recorder, kvRaftView)`
- `raft.NewCommitDurabilityWithSource(ids, recorder, kvRaftView)`

`kv.Config.ObserveApply` feeds the `raft.ApplyRecorder` for every applied entry
on every node, including replay after restart. The recorder is idempotent for
the same entry identity, so replay is safe.

### 11.2 Reused storage invariants

Register per node with a custom source:

```go
func kvStorageView(s *sim.Sim, id sim.NodeID) (storage.View, bool) {
    node, up := s.Node(id)
    if !up {
        return storage.View{}, false
    }
    v, ok := node.(interface{ StorageView() storage.View })
    if !ok {
        panic(fmt.Sprintf("kv: node %d has no StorageView", id))
    }
    return v.StorageView(), true
}
```

- `storage.NewMetadataInvariantWithSource(id, kvStorageView)` wrapped as
  `storage.metadata[id]`.
- `storage.NewChecksumsInvariantWithSource(id, kvStorageView)` wrapped as
  `storage.checksums[id]`.

The storage oracle/tombstone invariants are not reused directly because their
oracle models raw storage batches, including reserved KV keys, and the KV
scenario already checks logical tombstones and dedup. KV-level delete tests and
the storage checksum/metadata invariants cover the same failure surface without
maintaining a second full storage model.

### 11.3 `kv.applied`

For every ready node:

- `storage.View.AppliedIndex` is monotonic across the run.
- Before `CaughtUp`, storage stays at `BootDurableIndex`; after `CaughtUp`,
  `raft.View.LastApplied >= storage.View.AppliedIndex`.
- `\x00kv/applied` in the durable map equals `storage.View.AppliedIndex`, or is
  absent when the index is 0.
- Every pending response index is `> storage.View.AppliedIndex` and
  `<= raft.View.LastApplied`.
- Every queued apply index above `storage.View.AppliedIndex` is contiguous and
  starts at `storage.View.AppliedIndex+1`.
- A node with `CaughtUp` and
  `storage.View.AppliedIndex == raft.View.LastApplied` has no queued applies
  and no pending responses after the durable queue drains.

The invariant caches the last checked applied index per node and only
recomputes when it changes.

### 11.4 `kv.pipeline`

- Apply queue entries are in strictly increasing Raft index order with no gaps.
- Durable queue entries are in strictly increasing `AppliedIndex` order.
- `pendingResponses` keys are sorted for reporting; every key is within
  `(storage.View.AppliedIndex, raft.View.LastApplied]`.
- A response is never present for an entry that has not been applied.
- A batch's applied-op value equals its `Batch.AppliedIndex`.
- No batch mixes two different Raft indices.
- No user mutation batch is missing a dedup put when it is a first application.

`kv.pipeline` is a white-box invariant in package kv. Its constructor takes a
`func(*sim.Sim, sim.NodeID) (*Node, bool)` source, so it can inspect
`applyQueue`, `durableQueue`, `pendingResponses`, and submitted batch metadata
directly. The scenario registers it with a type assertion on the KV node.

### 11.5 `kv.dedup`

Using the optional `appliedLog` (enabled in scenarios):

- Applied command indices are strictly increasing within an incarnation.
- For each `(ClientID, Seq)`, the first occurrence applies the command exactly
  once; every later occurrence has `Duplicate=true`, the same fingerprint, the
  same cached response, and produces no user ops.
- The in-memory `dedup` map, restricted to keys touched by `appliedLog`,
  equals a replay of the first occurrences in `appliedLog`. Records recovered
  from storage before this incarnation are checked separately at boot.
- The durable dedup records in `storage.View.KV` equal the logical dedup
  records for every first application at or below
  `storage.View.AppliedIndex`; records above that watermark are not yet
  required to be durable.
- A fingerprint mismatch is an immediate panic; the negative test verifies the
  panic message and replay context.

### 11.6 `bank.conservation`

Armed when a node's genesis is complete. For each ready node, check both the
logical applied state and the durable storage state when not recovering:

```text
for each account key:
    key must be present
    value length == 8
    balance = big-endian u64
    balance <= 100000
sum(balances) == 100000
```

Underflow is impossible by construction: the CAS checks the exact source
balance, the client only submits when the read balance is at least the amount,
and a concurrent change makes the condition fail. A corrupted underflowed
value is therefore a huge integer and fails the per-account bound and the sum.

- Check only when the node's applied index or durable applied index changes;
  cache the last checked indices.
- A node that is down or recovering is skipped until it is ready, then checked
  immediately.
- The durable state may lag the logical state, but each individual batch is
  atomic and a transfer's two balance writes are in the same batch, so the
  durable sum is also exactly 100000 once genesis is complete.

### 11.7 `bank.ledger`

- Every ledger key is well-formed and decodes to a valid transfer record:
  23 bytes, version 1, `from`/`to` in 0..99, `amount` in 1..1500, non-zero
  client/seq matching the key, and `from != to`.
- Ledger keys are unique; the key contains `(client, seq)`.
- Replaying all ledger entries from the 1000-per-account initial state yields
  exactly the current account balances on that node. Addition is commutative,
  so final balances are order-independent.
- A per-incarnation running balance model starts from the recovered durable
  balance snapshot at boot (or from genesis on a fresh node) and applies
  successful transfer commands in `appliedLog` order. Every debit must have
  enough funds, and no credit may push a balance above 100000. Apply order, not
  ledger-key order, is required because a destination may spend its received
  funds in a later transfer. A restart resets the model from the new
  incarnation's recovered durable state.
- The set of successful transfer responses observed by clients equals the set
  of ledger entries at finalization. The invariant is constructed with the
  scenario's successful-transfer recorder, which stores `(client, seq, from,
  to, amount, ledgerKey)` once per completed logical Batch, keyed by
  `(client, seq)`. A transfer that committed but whose response was lost must
  be retried until the client observes the cached OK, so the sets match once all
  clients are idle.
- Full ledger replay runs when the ledger count changes and at finalization; it
  is not repeated on every simulator event when nothing changed.

### 11.8 `bank.convergence`

Final-only checks across all five nodes:

- all five nodes up, not recovering, and `CaughtUp`;
- exactly one Raft leader;
- all nodes have the same `CommitIndex`, `LastApplied`, and durable
  `AppliedIndex`;
- no queued applies, pending responses, or busy storage pipelines;
- all `kv.LogicalHash` values equal;
- all durable user-state hashes (sorted user key/value bytes from
  `storage.View.KV`, ignoring per-storage-batch sequence numbers) equal;
- conservation and ledger checks pass on every node.

Full `storage.Snapshot()` equality is not required because WAL ids, table ids,
compaction layout, and phase counters are per-node. The logical hash is the
convergence contract.

### 11.9 Negative invariant tests

Every invariant gets a deliberately broken view or record and must fail with a
specific message:

- `TestKVAppliedCatchesDurableRegression`
- `TestKVAppliedCatchesResponseBeforeSync`
- `TestKVPipelineCatchesApplyGap`
- `TestKVDedupCatchesConflictingFingerprint`
- `TestKVDedupCatchesReappliedMutation`
- `TestBankConservationCatchesLostCent`
- `TestBankConservationCatchesNegativeBalance`
- `TestBankLedgerCatchesDoubleTransfer`
- `TestBankLedgerCatchesBalanceMismatch`
- `TestBankConvergenceCatchesDivergentReplica`
- `TestPorcupineCatchesStaleRead` (adapter-level negative control)
- `TestPorcupineCatchesLostWrite` (adapter-level negative control)
- `TestPorcupineAcceptsRealHistory` (adapter-level positive control)

These mirror the Stage 3 negative-invariant style: inject a fake view source or
corrupt one field, not a production node.

---

## 12. Porcupine integration (Stage 4B)

### 12.1 Dependency

Add:

```text
github.com/anishathalye/porcupine v1.3.1
```

`go.mod` is currently dependency-free. Porcupine is the only external
dependency and is imported only from `_test.go` files in
`internal/scenarios`. `go mod tidy` must leave no other external modules. The
version is pinned; a later upgrade requires regenerating the linearizability
test evidence.

### 12.2 Model

The model state is a `map[string]string` of user keys:

```go
model := porcupine.Model{
    Init: func() interface{} {
        return cloneStringMap(initialState)
    },
    Step: func(state, input, output interface{}) (bool, interface{}) {
        st := state.(map[string]string)
        req := input.(kv.Request)
        resp := output.(kv.Response)
        next := cloneStringMap(st)

        switch req.Kind {
        case kv.RequestGet:
            value, found := st[string(req.Key)]
            if resp.Status != kv.StatusOK || resp.Found != found {
                return false, nil
            }
            if found && string(resp.Value) != value {
                return false, nil
            }
            return true, next

        case kv.RequestBatch:
            ok := true
            for _, cond := range req.Conditions {
                value, found := st[string(cond.Key)]
                if found != cond.Found {
                    ok = false
                    break
                }
                if cond.Found && value != string(cond.Value) {
                    ok = false
                    break
                }
            }
            if ok {
                if resp.Status != kv.StatusOK {
                    return false, nil
                }
                for _, op := range req.Ops {
                    switch op.Kind {
                    case kv.OpPut:
                        next[string(op.Key)] = string(op.Value)
                    case kv.OpDelete:
                        delete(next, string(op.Key))
                    }
                }
            } else if resp.Status != kv.StatusAborted {
                return false, nil
            }
            return true, next
        }
        return false, nil
    },
    Equal: equalStringMaps,
    Hash:  hashStringMap,
}
```

- `Equal` and `Hash` are required because maps are not comparable.
- `Partition` is nil for Stage 4; multi-key CAS batches cross partitions, so
  per-key partitioning would be unsound. Histories are kept small enough for the
  single-partition checker.
- `DescribeOperation` and `DescribeState` are optional; they are implemented for
  readable failure output.

### 12.3 History adapter

`internal/scenarios/kv_test.go` converts scenario history records into
`[]porcupine.Operation`. The adapter:

- indexes clients to zero-based IDs;
- copies command and response values so later mutation cannot affect the
  history;
- asserts `Call <= Return`;
- drops nothing silently; an incomplete operation is a test failure.

The checker is:

```go
result := porcupine.CheckOperationsTimeout(model, history, 30*time.Second)
if result != porcupine.Ok {
    t.Fatalf("history not linearizable: %s\nreplay: %s", result, replay)
}
```

`Unknown` (timeout) is a test failure, not an acceptance.

### 12.4 Test cases

- `TestKVLinearizable`: 3 clients, 16 keys, seed 42, 500 ticks, full history,
  expects `Ok`.
- `TestKVLinearizableWithRetries`: higher drop permille and shorter retry
  intervals; still expects `Ok`.
- The 4B gate runs `TestKVLinearizable` with `-count=5` to catch nondeterminism
  in history recording or adapter state.
- `TestBankLinearizableShort` (4C): 8 accounts, 2 clients, 250 ticks, transfers
  with CAS aborts; expects `Ok`. This exercises multi-key batches without the
  cost of the full 100-account bank history.
- `TestPorcupineCatchesStaleRead`: take a real history, replace one successful
  Get output with a value that never existed at that key, expect `Illegal`.
- `TestPorcupineCatchesLostWrite`: take a real history in which a later Get
  observed a completed Put, remove that Put, and expect `Illegal`. The write
  must be observed, otherwise dropping it could still be linearizable.

The 10,000-seed stress runs do not invoke Porcupine. Fast multi-seed tests do
not invoke Porcupine beyond the dedicated linearizability tests.

### 12.5 Why log-serialized reads pass Porcupine

The model only sees completed operations and their intervals. The real system
linearizes every command at its Raft apply index. Retries produce duplicate log
entries, but dedup returns the result from the first application. The first
application's index lies inside the logical operation's interval because the
client sent the first attempt at or after `Call` and received the final response
at or after that application. Therefore the model can place the operation at
that index. No special read-index proof or clock assumption is needed.

---

## 13. Sub-phase plan and gates

### 13.1 Stage 4A — Integration and dedup

Deliverables:

- `sim.SyncFile` and per-file sync tests.
- Namespaced env wrappers and tag-domain tests.
- KV package skeleton: config, codec, command validation, node lifecycle.
- Storage-first boot and deterministic genesis.
- Embedded Raft with suppression, pending/ack.
- Apply queue, storage batch construction, `OnDurable` queue, durable response.
- Dedup schema and recovery resume.
- Basic `kv` scenario without chaos, with convergence checks.
- Unit tests for exactly-once, duplicate fingerprints, crash before/after sync,
  restart replay, and recovery skip.

4A gate:

```sh
gofmt -l internal/sim internal/raft internal/storage internal/kv internal/scenarios cmd/simctl
go test ./internal/sim ./internal/raft ./internal/storage ./internal/kv -count=5
go test ./internal/scenarios -run TestKV -count=5
go test ./...
go test -race ./...
go vet ./...
```

No 4A code is accepted until the dedup and durable-response tests pass.

### 13.2 Stage 4B — Linearizable reads, retries, Porcupine

Deliverables:

- Log-serialized `Get` and read durability.
- Client protocol, leader hints, timer-driven retries.
- History recorder and Porcupine model/adapter.
- Positive and negative Porcupine tests.
- KV scenario with drops/delays/partitions and retries, no bank yet.
- KV same-seed, different-seed, interleaved, and replay-prefix determinism
  tests.
- Invariants `kv.applied`, `kv.pipeline`, `kv.dedup`.

4B gate:

```sh
go test ./internal/kv -count=5
go test ./internal/scenarios -run 'TestKVLinearizable|TestPorcupine' -count=5
go test ./internal/scenarios -run 'TestKV(SameSeed|DifferentSeeds|Interleaved|ReplayPrefix)' -count=5
go test ./...
go test -race ./...
go vet ./...
```

The gate requires a real history that Porcupine accepts and a perturbed history
that Porcupine rejects. A checker that never returns `Illegal` is not sufficient.

### 13.3 Stage 4C — KV and bank chaos, convergence, stress

Deliverables:

- Full `kv` chaos scenario and finalizer.
- Full `bank` scenario with 100 accounts, 100,000 total, transfers, ledger,
  insufficient funds, retries, and chaos.
- Invariants `bank.conservation`, `bank.ledger`, `bank.convergence`.
- CLI `kv`/`bank` scenarios.
- Golden traces `testdata/stage4/kv-seed-42.trace` and
  `testdata/stage4/bank-seed-42.trace`.
- Makefile targets.
- Fast multi-seed tests (default 50) and 10,000-seed stress targets.
- Negative invariant tests and README `S4-00N` bug log entries.

4C gate:

```sh
gofmt -l internal/sim internal/raft internal/storage internal/kv internal/scenarios cmd/simctl
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
go test ./internal/sim -count=5
go test ./internal/raft -count=5
go test ./internal/storage -count=5
go test ./internal/kv -count=5
go test ./internal/scenarios -run TestKVSameSeedProducesIdenticalTrace -count=5
go test ./internal/scenarios -run TestBankSameSeedProducesIdenticalTrace -count=5
go test ./internal/scenarios -run 'TestBankLinearizableShort|TestPorcupine' -count=5
go test ./internal/scenarios -run TestKVGoldenTraceSeed42
go test ./internal/scenarios -run TestBankGoldenTraceSeed42
go test ./internal/scenarios -run TestKVSameSeedAcrossProcesses
go test ./internal/scenarios -run TestBankSameSeedAcrossProcesses
go test ./internal/scenarios -run TestKVMultiSeed -count=1
go test ./internal/scenarios -run TestBankMultiSeed -count=1
make stress-kv SEEDS=10000
make stress-bank SEEDS=10000
go run ./cmd/simctl -seed 42 -scenario kv -ticks 500 -trace
go run ./cmd/simctl -seed 42 -scenario bank -ticks 650 -trace
```

Every command must pass before Stage 4 is presented for approval.

---

## 14. Verification matrix

| Area | Test | What it proves |
|------|------|----------------|
| Per-file sync | `TestSyncFileSyncsOnlyNamedFile` | No cross-subsystem early durability |
| Stage 1 compatibility | existing `ping` golden test | No simulator regression |
| Stage 2 compatibility | `TestRaftGoldenTraceSeed42` | Raft trace/hash unchanged |
| Stage 3 compatibility | `TestStorageGoldenTraceSeed42` | Storage trace/hash unchanged |
| Raft suppression | `TestRaftSuppressedClientSendsNoResponses` | KV owns replies |
| Pending/ack | `TestRaftPendingClientAndAck` | No leaked pending refs |
| Codec | `TestKVCodecRoundTrip`, malformed cases | Deterministic, safe decoding |
| CAS | `TestKVBatchConditions` | Atomic multi-key semantics |
| Dedup | `TestKVDedupFirstAndDuplicate` | Exactly-once mutation |
| Dedup conflict | `TestKVDedupConflictingFingerprint` | Sequence misuse detected |
| Durable reply | `TestKVResponseAfterSync` | Rule #7 |
| Crash before sync | `TestKVCrashBeforeSyncNoReply` | No premature ack |
| Crash after sync | `TestKVCrashAfterSyncCachedReply` | Retry gets durable result |
| Recovery resume | `TestKVRecoveryResumesAtDurableIndex` | No double apply |
| Reads | `TestKVLinearizable` | Linearizable read mechanism |
| Porcupine negative | `TestPorcupineCatchesStaleRead`, `TestPorcupineCatchesLostWrite` | Checker is not vacuous |
| KV determinism | same-seed trace/state hash, `-count=5` | Reproducibility |
| KV cross-process | CLI twice | Binary-level determinism |
| KV golden | seed 42 trace diff | Reviewed event sequence |
| KV multi-seed | 50 fast, 10,000 stress | Broad crash/retry coverage |
| Bank conservation | per-step and final | Exact 100,000 |
| Bank ledger | replay and set equality | No double/lost transfer |
| Bank convergence | all five logical hashes | Replica agreement |
| Bank determinism | same-seed/cross-process/golden | Reproducibility |
| Bank multi-seed | 50 fast, 10,000 stress | Broad bank chaos coverage |
| Chaos coverage | counters | Intended phases actually hit |
| Negative invariants | each `Test...Catches...` | Invariants fail when broken |

Determinism tests:

- `TestKVSameSeedProducesIdenticalTrace` / `TestBankSameSeedProducesIdenticalTrace`
  run the same seed five times and compare trace hash + state hash.
- `TestKVDifferentSeedsDiffer` / `TestBankDifferentSeedsDiffer` guard against a
  scenario that ignores the seed.
- `TestKVInterleaved` / `TestBankInterleaved` step two sims together and compare
  each prefix to a solo run.
- `TestKVReplayPrefixIndependentOfEnd` / `TestBankReplayPrefixIndependentOfEnd`
  run to a shorter end tick and require the longer run's prefix to match.
- Cross-process tests build `simctl`, run it twice, and compare full output plus
  the `trace-hash`/`state-hash` lines.

Multi-seed tests:

```go
var kvSeeds = flag.Int("kv-seeds", 50, "seeds for TestKVMultiSeed")
var bankSeeds = flag.Int("bank-seeds", 50, "seeds for TestBankMultiSeed")
```

Each seed runs to its default end with all invariants, requires a healthy final
state, and logs progress every 1000 seeds during stress. A failure prints the
seed, scenario, end tick, and exact replay command.

---

## 15. Golden traces and Makefile

Golden files:

- `testdata/stage4/kv-seed-42.trace`
- `testdata/stage4/bank-seed-42.trace`

The tests mirror Stage 3's `-update` pattern. The traces are reviewed for:

- storage recovery and genesis before Raft starts;
- Raft election and log persistence;
- command apply, storage WAL append/sync, and only then a client response;
- crash/restart and replay;
- dedup hits on retries;
- final convergence events.

Makefile additions:

```make
.PHONY: sim-kv sim-bank stress-kv stress-bank golden-stage4

sim-kv:
	$(GO) run ./cmd/simctl -seed 1 -scenario kv -ticks 500 -trace

sim-bank:
	$(GO) run ./cmd/simctl -seed 1 -scenario bank -ticks 650 -trace

stress-kv:
	$(GO) test ./internal/scenarios -run TestKVMultiSeed -count=1 \
		-timeout 120m -args -kv-seeds=$(SEEDS)

stress-bank:
	$(GO) test ./internal/scenarios -run TestBankMultiSeed -count=1 \
		-timeout 120m -args -bank-seeds=$(SEEDS)

golden-stage4:
	$(GO) test ./internal/scenarios -run 'Test(KV|Bank)GoldenTraceSeed42' -update
```

CLI:

- `cmd/simctl` accepts `kv` and `bank`.
- The unknown-scenario error lists all five scenarios.
- Replay commands include the correct default end tick.

---

## 16. Failure reporting, replay, and bug log

The simulator's existing failure report records seed, step, tick, scenario,
trace hash, state hash, and panic/invariant text. Stage 4 adds:

- the KV node ID and lifecycle stage (`storage-recover`, `genesis`,
  `raft-recover`, `serving`);
- the Raft index and client `(ID, Seq)` when an apply/dedup failure occurs;
- the storage `AppliedIndex` and last durable batch index;
- the bank attempt number and insufficient-funds/abort counters where relevant.

Every simulator-caught bug is logged in `README.md` starting at `S4-001` with:

- seed;
- scenario and end tick;
- symptom;
- root cause;
- fix;
- regression test name.

The README bug-log table is extended with a Stage 4 paragraph and rows. If no
bug is found before a gate, the table states "none found" for that gate; it is
not left ambiguous.

Replay examples:

```sh
go run ./cmd/simctl -seed <N> -scenario kv -ticks 500 -trace
go run ./cmd/simctl -seed <N> -scenario bank -ticks 650 -trace
```

---

## 17. Out of scope

- Raft snapshots, log compaction, and membership changes.
- ReadIndex, leader leases, and follower reads.
- Multi-key transactions beyond the atomic condition/op `Batch` primitive.
- General SQL, sharding, or a query language.
- Values larger than the Raft log entry cap; KV values are capped at 3500 bytes
  and commands at 4000 bytes.
- Dedup table garbage collection; dedup entries persist for the run.
- Block cache, disk-resident reads, or storage format changes.
- Real networking, real files, real clocks, goroutines, or channels in
  simulated code.
- Performance optimization beyond the 10,000-seed stress budget.

---

## 18. Risks and mitigations

| Risk | Mitigation |
|------|------------|
| Shared-disk sync couples subsystems | `SyncFile`; Stage 2/3 golden compatibility tests |
| Tag collisions | 2-bit domain namespace; raw tags limited to 62 bits |
| Callback reentrancy | Apply/OnDurable queue only; outer node drains after callbacks |
| Raft sends an early committed response | Suppression flag; KV owns all responses; focused tests |
| Dedup state and user state diverge | One atomic storage batch per entry; `kv.dedup` invariant |
| A crash loses a response but not the effect | Durable dedup record; retry returns cached result |
| Replay double-applies | `storage.View.AppliedIndex` resume point; skip `<= index` |
| Read returns undurable state | Read is a log entry; response waits for its batch sync |
| Porcupine too slow or times out | Small histories; 30s timeout; Unknown fails; no stress Porcupine |
| Porcupine checker is vacuous | Negative stale-read/lost-write tests |
| Bank conservation breaks under CAS | Apply-time conditions + atomic batch + ledger invariant |
| Bank setup transient violates conservation | Genesis before Raft; invariant skips incomplete nodes |
| Map iteration nondeterminism | Sorted keys in codecs, snapshots, hashes, and reports |
| Log grows past 4 MiB | Bounded Stage 4 workloads; no compaction in scope |
| 10,000-seed stress too slow | Bounded 100-account scans only when applied indices change; progress logging; 120m timeout |
| Stage 1–3 regressions | Full existing suite plus golden trace compatibility gate |

---

## 19. Approval checklist

Before implementation begins, please confirm or change:

1. One simulator node per KV replica with `raft/` and `store/` file namespaces.
2. A new `sim.Env.SyncFile` and per-file sync in Raft and storage.
3. Storage-first boot and queue-and-drain callbacks.
4. Raft `SuppressClientResponses` plus `PendingClient`/`AckClient`.
5. Log-serialized reads as the Stage 4 linearizable read mechanism.
6. Dedup for every command, including reads, with one storage batch per Raft
   entry.
7. Atomic condition/op `Batch` as the bank transfer primitive.
8. Deterministic local `InitialState` genesis before Raft starts.
9. Raising Raft's client data cap to 4080 and capping KV commands at 4000.
10. Porcupine only in tests, with single-partition histories and a 30s timeout.
11. Logical state hash convergence instead of full storage snapshot equality.
12. The 4A/4B/4C split and the gate commands above.

4A, 4B, and 4C are complete and approved (2026-12-11); Stage 4 is complete.

---

## Appendix A — Exact constants

```go
// KV
const (
    KVFormatVersion     = 1
    MaxCommandBytes     = 4000
    MaxKeyBytes         = 256
    MaxValueBytes       = 3500
    MaxBatchOps         = 60
    MaxConditions       = 60
    MaxErrorBytes       = 512
    MaxInitialStateKeys = 1024
    MaxInitialStateBytes = 1 << 20
    MaxClientID         = 65535
)

// Raft
const (
    maxEntryBytes  = 4096
    maxClientBytes = 4080
)

// KV scenario
const (
    KVScenario     = "kv"
    KVNodeCount    = 5
    KVClientCount  = 3
    KVKeyCount     = 16
    KVChaosStart   = sim.Tick(40)
    KVChaosEnd     = sim.Tick(240)
    KVClientStop   = sim.Tick(380)
    KVFinalize     = sim.Tick(420)
    KVFinalCheck   = sim.Tick(480)
    DefaultKVEnd   = sim.Tick(500)
)

// Bank scenario
const (
    BankScenario       = "bank"
    BankNodeCount      = 5
    BankClientCount    = 4
    BankAccountCount   = 100
    BankInitialBalance = 1000
    BankTotal          = 100000
    BankChaosStart     = sim.Tick(120)
    BankChaosEnd       = sim.Tick(350)
    BankClientStop     = sim.Tick(450)
    BankFinalize       = sim.Tick(500)
    BankFinalCheck     = sim.Tick(600)
    DefaultBankEnd     = sim.Tick(650)
)
```

## Appendix B — Apply pipeline pseudocode

```text
on raft.Apply(entry):
    observe(entry)
    applyQueue.append(clone(entry))

after every Raft callback:
    drainApply()
    drainDurable()

drainApply():
    lastSubmitted = durableIndex
    for entry in applyQueue:
        if entry.Index <= durableIndex:
            continue
        if entry.Index != lastSubmitted+1:
            panic("apply gap")
        if entry.Kind == Noop:
            ops = [appliedOp(entry.Index)]
            response = nil
        else:
            envelope = decodeRaftClientRequest(entry.Data)
            req = decodeKVCommand(envelope.Data)
            if req.ClientID != envelope.ClientID || req.Seq != envelope.Seq:
                panic("client identity mismatch")
            fp = fingerprint(envelope.Data)
            if cached, ok := dedup[envelope.ClientID, envelope.Seq]; ok:
                if cached.fingerprint != fp:
                    panic("dedup fingerprint conflict")
                ops = [appliedOp(entry.Index)]
                response = cached.response
            else:
                result, userOps = apply(req)
                dedup[envelope.ClientID, envelope.Seq] = record(fp, result)
                ops = userOps + [dedupOp(envelope), appliedOp(entry.Index)]
                response = result
        if raft.PendingClient(entry.Index):
            pendingResponses[entry.Index] = response
        submitStorageBatch(AppliedIndex=entry.Index, Ops=ops)
        lastSubmitted = entry.Index
    applyQueue.clear()

on storage.OnDurable(batch):
    durableQueue.append(clone(batch))

drainDurable():
    for batch in durableQueue:
        if batch.AppliedIndex == 0:
            advanceGenesis(batch)
            continue
        if batch.AppliedIndex <= durableIndex:
            panic("durable regression")
        durableIndex = batch.AppliedIndex
        if response, ok := pendingResponses[batch.AppliedIndex]; ok:
            view = raft.View()
            observeResponse(response, storageView())
            sendKVResponse(response, view.Term, view.LeaderID)
            raft.AckClient(batch.AppliedIndex)
            delete(pendingResponses, batch.AppliedIndex)
```

## Appendix C — Bank CAS invariant

For every successful transfer `t` with source `a`, destination `b`, amount `m`:

```text
before: balance(a) = x, balance(b) = y, ledger(a,b,client,seq) absent
after:  balance(a) = x - m, balance(b) = y + m, ledger(a,b,client,seq) present
```

All three postconditions are written in one storage batch with one
`AppliedIndex`, so every durable/applied state conserves:

```text
sum(all accounts) = 100000
```

A retry of the same `(client, seq)` returns the cached OK/Aborted result and
does not write the ledger again.
