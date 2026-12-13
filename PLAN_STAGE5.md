# Stage 5 — Sharded KV and Multi-Shard Two-Phase Commit

**Status:** Approved 2026-12-13. 5A is complete; 5B and 5C remain gated.
**Date:** 2026-12-12 (approved 2026-12-13).
**Scope:** Add `internal/shard` (2–4 independent 5-node Raft + storage + KV
groups, a deterministic router, and direct single-shard `Put`/`Get`/`Delete`/
`Transfer`), add `internal/txn` (deterministic two-phase commit over Raft groups
for all-or-nothing cross-shard transfers), and add the `shard-bank` scenario:
100 accounts × ₹1,000 = ₹100,000 with intra-shard and cross-shard transfers
under crashes, restarts, partitions, drops, and delays.
**Depends on:** Stage 4 complete and approved (implementation `510e4fc`, docs
`462eacb`), which depends on Stage 3 (`20bb54f`) and Stage 2 (`c8bac13`).
**Approval gate:** This document must be approved before any Stage 5 code is
written. Implementation then proceeds in three separately gated sub-phases:
**5A**, gate; **5B**, gate; **5C**, gate.

> **Approved 2026-12-13.** Stage 5 is implemented in three separately gated
> sub-phases: **5A** (complete), **5B** (next), and **5C**. No 5B code starts
> until the 5A gate evidence is reviewed.

---

## 1. Starting point and non-negotiable constraints

Stage 5 composes the approved Stage 4 KV actor. It does not modify Raft,
storage, or the KV state machine. Each shard is a fully independent five-node
Raft group with its own disks, KV state, dedup table, and leader. There is no
cross-shard Raft log and no shared storage between shards.

### 1.1 Approved surfaces Stage 5 composes

- `internal/sim`: one actor per `sim.NodeID`, one private disk namespace per
  node, crash/restart with visible bytes reverted to durable bytes, one seeded
  PRNG, one event queue, one trace, and invariants after every event.
- `internal/raft`: five-node leader election, replication, crash-safe
  `raft.meta`/`raft.log`, per-entry apply, `(ClientID, Seq)` client requests,
  and `View()`.
- `internal/storage`: WAL + LSM with atomic `Batch.AppliedIndex`,
  `SyncFile` durability, recovery, and metadata/checksum invariants.
- `internal/kv`: storage-first boot, chunked genesis, queue-and-drain
  apply/durable pipeline, log-serialized `Get`, CAS `Batch`, durable dedup,
  `View()`, `StorageView()`, `LogicalHash()`, and the existing Raft/storage/KV
  invariants.
- `internal/scenarios`: deterministic client/chaos/finalizer patterns, history
  recording, transfer recording, conservation/ledger/convergence checks, and
  golden-trace/determinism/stress tests.
- `cmd/simctl`: scenario dispatch and trace/state hash output.

### 1.2 What is missing and must be designed here

1. **Topology.** A deterministic way to allocate 2–4 independent five-node
   groups, partition account keys, and keep client IDs disjoint.
2. **Routing.** A pure function from a logical key to exactly one shard, with
   an explicit, auditable exception for shard-qualified protocol keys.
3. **Direct operations.** A single-shard API surface for `Put`, `Get`,
   `Delete`, and same-shard `Transfer` that uses the existing KV CAS batch.
4. **Atomic cross-shard transfer.** A two-phase commit protocol whose
   `Prepare`, `Commit`, and `Abort` records are themselves replicated through
   each participant shard's Raft group.
5. **Crash/partition safety.** Every protocol decision must survive a crash of
   any participant, coordinator driver, or leader, and a partition must never
   produce a partial commit.
6. **Per-step conservation.** Cross-shard money is in flight between the
   from-side commit and the to-side commit. The invariant must count escrow and
   in-transit funds explicitly, prove that no value is created or destroyed,
   and prove that the final account sum is exactly 100,000.
7. **Exactly-once semantics.** Retries, duplicate Raft applies, leader changes,
   and recovery must not double-apply a transfer, double-credit a destination,
   or double-write a ledger entry.
8. **Determinism.** Same seed + same binary + same topology = byte-identical
   trace and state. No unsorted map iteration may affect behavior.
9. **Layering.** `internal/sim` must never import `internal/shard` or
   `internal/txn`. `internal/kv` must never import them either. Enforce this
   statically.

### 1.3 Non-negotiable rules

1. No goroutines, channels, `select`, wall clocks, real timers, real
   networking, external RNG, environment reads, or real filesystem access in
   simulated code.
2. All randomness comes from `sim.Env` in event order. The shard router, the
   transaction state machine, and the KV state machine draw no randomness.
3. No map iteration may influence behavior, RNG consumption, encodings, trace
   output, or state hashes. Every map traversal that affects output is sorted.
4. A client response is sent only after the storage `SyncFile` completion for
   the Raft entry that produced it.
5. A committed 2PC decision is durable before any participant is told to
   commit. A participant never applies a commit without a durable commit
   decision, and never aborts a prepared intent unilaterally.
6. Invariants run after every simulator step, not only at the end.
7. Same seed + same binary + same topology = byte-identical trace and final
   state. Stage 5 must not change the traces or state hashes of `ping`, `raft`,
   `storage`, `kv`, or `bank`. `sim.Version` stays `1`.
8. Porcupine remains test-only. Stage 5 adds no production dependency.
9. No cross-shard Raft, no shared disks, no membership changes, no log
   compaction/snapshots, no SQL, no dashboard, no real networking.

---

## 2. Design decisions requiring approval

These are the load-bearing choices. They are part of the plan and may be
changed before approval.

### D1 — Three shards by default, 2–4 supported

`shard-bank` defaults to **3 shards × 5 replicas = 15 server nodes + 4 clients
= 19 simulator nodes**. The topology is parameterized to 2, 3, or 4 shards.
`cmd/simctl` gains `-shards N` (default 3). The golden trace is fixed at 3.
The fast multi-seed suite and the 10,000-seed stress target cycle the shard
count deterministically by seed (`2 + ((seed+1) % 3)`, so seed 42 runs with 3
shards and matches the golden topology) so every topology is exercised. A
focused test pins each count explicitly.

Why: 3 shards gives a non-trivial router and guaranteed cross-shard transfers
without making the 10,000-seed stress run impractically slow. 2 and 4 are
covered by unit, focused scenario, and stress seeds.

### D2 — Deterministic FNV-1a router with shard-qualified protocol keys

Normal user keys (`acct/...`) map to `fnv1a64(key) % shardCount`. Protocol and
note keys are **shard-qualified** and parsed explicitly:

```text
txn/<shard>/<client>/<transfer>/intent
txn/<shard>/<client>/<transfer>/decision
ledger/<shard>/<client>/<transfer>
note/<shard>/<client>/<n>
```

A `txn/`, `ledger/`, or `note/` key carries the target shard in its first path
component. The router validates that the digit is in range and returns that
shard. Direct clients may write normal hashed keys and shard-qualified `note/`
keys only; `txn/` and `ledger/` are protocol-reserved and rejected by
`ValidateUserKey`. This keeps the router authoritative for every key while
allowing 2PC to place an intent on the participant that owns it.

Why: hashing txn metadata would randomly place an intent on a shard that is not
a participant. Shard-qualified keys make placement explicit, inspectable, and
deterministic without adding a second routing mechanism.

### D3 — The from-account shard is the transaction's primary

For a cross-shard transfer, the **from shard** is the primary. It stores the
durable commit/abort decision and combines that decision with the from-side
resolution in one atomic KV batch. The to shard stores only its prepared intent
and its resolution.

Why: the from shard already owns the escrow after `Prepare`. Writing the
decision and resolving the escrow in one atomic storage batch removes the
window "decision is durable but the from side is unresolved". The to side is
idempotent and can be retried.

### D4 — Stateless, client-driven coordinator state machine

There is no dedicated coordinator Raft group and no coordinator voter. The
transaction coordinator is a deterministic state machine in `internal/txn`
owned by the scenario client. The durable decision lives on the primary
participant's Raft group; given the transaction descriptor, all coordinator
state can be reconstructed by reading the decision and the participant intents
after a restart.

Why: a separate five-node coordinator group adds a second consensus dependency
and does not improve safety—the decision is already replicated. The coordinator
is a protocol driver, not a stateful service. Blocking when the decision is
unknown is correct 2PC behavior. The scenario guarantees liveness by retrying
the identical commands; unit tests reconstruct a fresh coordinator from
durable records.

### D5 — Escrow model and in-flight conservation

`Prepare(from)` atomically moves `amount` from the from account into the
transaction's intent record (escrow). `Prepare(to)` creates a claim but moves
no money. The commit decision converts the from escrow into "in transit"; the
to resolution credits the destination. Abort restores the from escrow.

The conservation invariant is:

```text
sum(all account balances)
+ sum(prepared from-intents)
+ sum(committed decisions whose participants are not all committed)
= 100,000
```

Equivalently: money is in exactly one place—an account, a prepared from-intent,
or an in-transit decision. This is checked on the causally consistent
ready-leader cut (see §9.6) whenever every shard has one. The final state has
no prepared intents and no in-transit decisions, so the account sum alone is
exactly 100,000.

### D6 — Same-shard transfers are direct CAS, not 2PC

If `from` and `to` route to the same shard, the client uses one KV `Batch` with
CAS conditions on both balances and the ledger key, exactly like Stage 4. This
is atomic in one Raft entry and requires no coordinator. Cross-shard transfers
always use 2PC. The scenario exercises both paths and both `Put`/`Get`/`Delete`
and same-shard `Transfer` on the direct API.

Why: 2PC for a single shard is unnecessary latency and extra state. Direct CAS
is already proven by Stage 4.

### D7 — Separate logical transfer IDs from KV command sequences

Each client has a monotonically increasing **transfer ID** (logical operation
identity) and a separate monotonically increasing **command sequence** (the KV
`(ClientID, Seq)` dedup key). A 2PC transaction uses several KV commands, each
with a distinct command sequence, but one stable transfer ID. Retries reuse the
exact same command sequence and payload.

Why: Stage 4 could use one sequence per transfer because a transfer was one
`Batch`. Stage 5 transfers span multiple phases; reusing one KV sequence for
different payloads would violate KV dedup fingerprinting.

### D8 — Protocol records are ordinary user keys

All intents, decisions, and ledgers use ordinary KV keys (no `0x00` prefix), so
they flow through the existing KV codec, Raft log, dedup, WAL, and recovery
unchanged. `internal/kv` gains no knowledge of sharding or 2PC.

### D9 — No KV/Raft/storage changes

Stage 5 is a composition layer above `internal/kv`. The only existing code
changes are test-only static guards, scenario dispatch, the `-shards` CLI flag,
Makefile targets, and documentation. If implementation discovers a missing KV
capability, it stops and asks for a plan amendment rather than silently
changing Stage 4 semantics.

### D10 — Ready-leader, causally consistent global checks

Cross-shard invariants read each shard's **ready leader**: the leader must have
`LastApplied == CommitIndex == LastLogIndex`, durable storage caught up
(`DurableIndex == RaftApplied == StorageApplied`, not storage-busy), and no
queued applies or pending responses. If any shard has no ready leader, the
global check skips that step; the final check requires every shard ready and
every replica converged.

A ready leader's log contains every previously committed entry (Raft leader
completeness), and `LastLogIndex == CommitIndex` proves all of them are
committed; `LastApplied` and the storage watermark prove they are applied and
durable. So the cut cannot miss a committed cross-shard record. The
`LastLogIndex == CommitIndex` condition deliberately skips the window after an
election, when a leader has a prior-term committed entry in its log but has not
yet committed its current-term no-op—the exact window where the old leader's
applied records may be missing from the live set. Highest-`RaftApplied`
selection is not sufficient because the replica that applied a record may be
down.

---

## 3. Package layout and ownership

```text
internal/sim        (unchanged)  no imports of shard/txn/scenarios
internal/raft       (unchanged)  -> sim
internal/storage    (unchanged)  -> sim
internal/kv         (unchanged)  -> sim, raft, storage
internal/shard      (new)        -> sim, kv
internal/txn        (new)        -> sim, kv, shard
internal/scenarios  (new files)  -> sim, raft, storage, kv, shard, txn
cmd/simctl          (dispatch)
```

New files:

```text
internal/shard/
  router.go          # topology, node IDs, key -> shard, validation
  router_test.go
  direct.go          # Put/Get/Delete/same-shard Transfer request builders
  direct_test.go
  genesis.go         # deterministic account partition for InitialState
  genesis_test.go

internal/txn/
  codec.go           # intent/decision/ledger records, keys, CRC, validation
  codec_test.go
  coordinator.go     # deterministic 2PC state machine
  coordinator_test.go
  backend_test.go    # in-memory KV-semantics backend for crash/partition tests

internal/scenarios/
  shard_bank.go          # scenario, topology, chaos, finalizer, final check
  shard_bank_client.go   # client transport + coordinator driving
  shard_bank_progress.go # coverage counters
  shard_bank_ledger.go   # Stage 5 ledger helpers and transfer recorder
  shard_bank_invariant.go # shard.conservation, txn.atomicity, txn.records, ledger checks
  shard_bank_test.go     # determinism, golden, multi-seed, coverage
  shard_bank_invariant_test.go

testdata/stage5/shard-bank-seed-42.trace
```

`internal/scenarios` remains the only package that knows about the bank
workload, account values, and scenario timings. `internal/txn` owns the protocol
and its records; `internal/shard` owns topology and routing.

---

## 4. Shard topology and router

### 4.1 Node ID allocation

```go
const ShardReplicas = 5

func ShardNode(id ShardID, replica int) sim.NodeID {
    return sim.NodeID(1 + int(id)*ShardReplicas + replica) // replica 0..4
}
```

| Shards | Server IDs | Clients |
|-------:|------------|---------|
| 2 | 1–10 | 21–24 |
| 3 | 1–15 | 21–24 |
| 4 | 1–20 | 21–24 |

Client IDs start at 21 so they are disjoint from every supported server range.
Each shard's KV peers are exactly its own five node IDs; there are no
cross-shard peers or timers.

### 4.2 Router

```go
type ShardID uint8

type Topology struct {
    ShardCount int // 2..4
    Replicas   int // must be 5
}

type Router struct {
    topo Topology
    nodes [][]sim.NodeID // sorted, one slice per shard
}

func NewRouter(shardCount int) (*Router, error)
func (r *Router) ShardCount() int
func (r *Router) Shard(key []byte) (ShardID, error)
func (r *Router) NodeIDs(id ShardID) []sim.NodeID // returned slice is a copy
func (r *Router) AllNodeIDs() []sim.NodeID       // returned slice is a copy
func (r *Router) ValidateUserKey(key []byte) error
```

`Shard` rules, in order:

1. Reject empty keys, keys longer than `kv.MaxKeyBytes`, and keys whose first
   byte is `0x00` (reserved by the KV state machine).
2. If the key starts with `txn/`, `ledger/`, or `note/`, parse the next single
   ASCII digit `d`; require `d < ShardCount` and a following `/`; return
   `ShardID(d)`. The rest of the key must be non-empty. Any malformed
   shard-qualified form is rejected.
3. Otherwise return `ShardID(fnv1a64(key) % uint64(ShardCount))`.

`fnv1a64` is a local, fixed FNV-1a implementation (the same algorithm already
used by the simulator's hashes). No randomness, no map iteration.

`ValidateUserKey` allows normal keys that hash to a shard and `note/` keys in
exact shard-qualified form. It rejects `txn/` and `ledger/` keys for direct
clients, malformed note keys, `0x00` keys, empty keys, and overlong keys. The
direct request builders call it and additionally require the returned shard to
match the caller's intended shard.

### 4.3 Config map

The "config map" is the deterministic, sorted map from shard ID to its five
node IDs:

```go
[
  {ID: 0, Nodes: [1, 2, 3, 4, 5]},
  {ID: 1, Nodes: [6, 7, 8, 9, 10]},
  {ID: 2, Nodes: [11, 12, 13, 14, 15]},
]
```

It is exposed as slices, never as a behavior-affecting Go map. Tests assert the
exact map for 2, 3, and 4 shards, uniqueness of all IDs, sorted order, and
disjoint client IDs.

### 4.4 Genesis partition

`shard.Genesis(router, state)` takes a deterministic `map[string][]byte` and
returns one `map[string][]byte` per shard:

```go
func Genesis(router *Router, state map[string][]byte) ([]map[string][]byte, error)
```

- iterate the input keys in sorted order (never Go map order);
- reject any key that fails `ValidateUserKey` (genesis may contain accounts and
  ordinary keys, never `txn/` or `ledger/` records);
- compute `router.Shard(key)` and copy the value into that shard's map;
- assert every shard is non-empty and the sum of key counts equals the input.

For `shard-bank`, `state` is `acct/000`..`acct/099`, each value the 8-byte
big-endian balance 1000. The router hashes the account keys, producing these
deterministic distributions (verified with the chosen FNV-1a):

| Shards | Distribution |
|-------:|--------------|
| 2 | 50 / 50 |
| 3 | 31 / 35 / 34 |
| 4 | 25 / 25 / 25 / 25 |

Each shard's `kv.Config.InitialState` contains only its own accounts. KV
genesis writes them before Raft starts, so every replica in a shard starts from
the same map and a genesis marker. No `txn/`, `ledger/`, or `note/` keys are in
genesis.

### 4.5 Direct single-shard operations

`internal/shard/direct.go` builds ordinary `kv.Request`s:

```go
type ValueCodec interface {
    EncodeBalance(uint64) []byte
    DecodeBalance([]byte) (uint64, bool)
}

func PlanPut(r *Router, key, value []byte) (ShardID, kv.Request, error)
func PlanGet(r *Router, key []byte) (ShardID, kv.Request, error)
func PlanDelete(r *Router, key []byte) (ShardID, kv.Request, error)
func PlanTransfer(r *Router, codec ValueCodec, from, to []byte,
    fromBalance, toBalance, amount uint64,
    ledgerKey, ledgerValue []byte,
) (ShardID, kv.Request, bool, error) // ok=false when cross-shard
```

`ValueCodec` is satisfied by the scenario's `txn.Codec`; `internal/shard` never
imports `internal/txn`. It keeps account value encoding out of the router and
request builder, just like the ledger value is passed in already encoded.

- `PlanPut`: `RequestBatch` with one `OpPut`; the key must be a valid direct
  user key (normal hashed or shard-qualified `note/`).
- `PlanGet`: `RequestGet`; same key validation.
- `PlanDelete`: `RequestBatch` with one `OpDelete`; same key validation.
- `PlanTransfer`: requires `from != to`, `amount > 0`,
  `fromBalance >= amount`, `toBalance <= math.MaxUint64-amount`, both accounts
  on the same shard, `ledgerKey` in exact `ledger/<shard>/...` form on that
  same shard, and a non-empty `ledgerValue` no larger than `kv.MaxValueBytes`.
  `codec.EncodeBalance` produces every condition/op value. Request:

```text
conditions: from found == codec.EncodeBalance(fromBalance)
            to   found == codec.EncodeBalance(toBalance)
            ledger absent
ops:        put from = codec.EncodeBalance(fromBalance - amount)
            put to   = codec.EncodeBalance(toBalance + amount)
            put ledger = ledgerValue
```

The caller sets `ClientID` and `Seq`. The same-shard transfer is one atomic
Raft entry and needs no coordinator. `PlanTransfer` returns `ok=false` for a
cross-shard pair; the scenario then builds a `txn.Descriptor` instead.

`internal/shard` owns only request construction and routing. It does **not**
import `internal/txn`; the caller passes the already-encoded ledger value
(built by `txn.EncodeLedger` in the scenario). The scenario owns leader hints,
timers, retries, and decoding.

---

## 5. Transaction keys and records

All records are fixed-size, big-endian, versioned, CRC32-protected, and
validated on decode. Values are far below `kv.MaxValueBytes`; keys are far
below `kv.MaxKeyBytes`. The ledger value is a new Stage 5 audit format; the
Stage 4 bank ledger format and recorder remain untouched.

### 5.1 Key layout

```text
txn/<shard>/<client:04d>/<transfer:020d>/intent
txn/<shard>/<client:04d>/<transfer:020d>/decision
ledger/<shard>/<client:04d>/<transfer:020d>
```

- The `<shard>` digit is validated by the router.
- The intent key exists on each participant shard (from and to); the shard
  prefix makes the two keys distinct.
- The decision key exists only on the primary (from) shard.
- The ledger key exists only on the primary shard for 2PC, or on the single
  shard for a direct transfer.

### 5.2 Intent record (39 bytes)

| Offset | Size | Field |
|-------:|-----:|-------|
| 0 | 1 | version = 1 |
| 1 | 1 | role: 1 = from, 2 = to |
| 2 | 1 | status: 1 = prepared, 2 = committed, 3 = aborted |
| 3 | 1 | from shard |
| 4 | 1 | to shard |
| 5 | 2 | from account index |
| 7 | 2 | to account index |
| 9 | 2 | client ID |
| 11 | 8 | transfer ID |
| 19 | 8 | amount |
| 27 | 8 | balance before (from debit or to pin) |
| 35 | 4 | CRC32 |

### 5.3 Decision record (30 bytes)

| Offset | Size | Field |
|-------:|-----:|-------|
| 0 | 1 | version = 1 |
| 1 | 1 | decision: 1 = commit, 2 = abort |
| 2 | 1 | from shard |
| 3 | 1 | to shard |
| 4 | 2 | from index |
| 6 | 2 | to index |
| 8 | 2 | client ID |
| 10 | 8 | transfer ID |
| 18 | 8 | amount |
| 26 | 4 | CRC32 |

### 5.4 Ledger record (30 bytes)

| Offset | Size | Field |
|-------:|-----:|-------|
| 0 | 1 | version = 1 |
| 1 | 1 | kind: 1 = direct, 2 = two-phase |
| 2 | 1 | from shard |
| 3 | 1 | to shard |
| 4 | 2 | from index |
| 6 | 2 | to index |
| 8 | 2 | client ID |
| 10 | 8 | transfer ID |
| 18 | 8 | amount |
| 26 | 4 | CRC32 |

The ledger is audit data, not money. It records every successful transfer
exactly once and lets the final check compare the client-observed successes
with the replicated shard state.

`internal/txn/codec.go` exports `EncodeIntent`/`DecodeIntent`,
`EncodeDecision`/`DecodeDecision`, `EncodeLedger`/`DecodeLedger`, and the
corresponding key builders/parsers. The scenario uses `EncodeLedger` for direct
transfers; `internal/shard` never imports `internal/txn` and treats the ledger
value as opaque bytes.

### 5.5 Validation

Decode rejects wrong versions, unknown role/status/decision/kind values,
out-of-range shard/account IDs, zero client/transfer/amount, CRC mismatches,
and descriptor mismatches. The key parser validates the exact
`txn/<shard>/<client:04d>/<transfer:020d>/{intent,decision}` and
`ledger/<shard>/<client:04d>/<transfer:020d>` shapes, and the record must agree
with the key on shard/client/transfer. A from intent's account index must route
to `fromShard`; a to intent's `to` index must route to `toShard`; a ledger's
`from` and `to` indices must route to the ledger's shard (direct) or to
`fromShard`/`toShard` (two-phase). Malformed data read by an invariant is a
test failure; malformed client input never reaches a shard because the
coordinator builds it from a validated descriptor.

---

## 6. Two-phase commit protocol

### 6.1 Transaction descriptor

```go
type Descriptor struct {
    Client     sim.NodeID
    Transfer   uint64
    From, To   []byte // account keys
    FromIndex  uint16
    ToIndex    uint16
    Amount     uint64
    FromShard  shard.ShardID
    ToShard    shard.ShardID
}

func NewDescriptor(r *shard.Router, codec Codec, client sim.NodeID,
    transfer uint64, from, to []byte, amount uint64,
) (Descriptor, error)
```

`NewDescriptor` derives `FromIndex`/`ToIndex` with `codec.AccountIndex`,
verifies `codec.AccountKey(index)` reproduces the exact key, and calls
`r.ValidateUserKey` on both keys. It rejects same-shard keys (use the direct
path), zero values, out-of-range indices, and keys that route to the wrong
shard. The transaction's primary shard is always `FromShard`. Account key
naming and value encoding stay in the scenario; `internal/txn` only sees the
`Codec` interface.

### 6.2 Participant state

Each participant stores exactly one intent key for the transaction. Its status
is the participant's resolution:

- `prepared`: `Prepare` succeeded; from side has escrowed the amount.
- `committed`: the commit decision is durable and this participant applied it.
- `aborted`: the abort decision is durable and this participant applied it.

Status transitions only `prepared -> committed` or `prepared -> aborted`.
An absent intent means `Prepare` never succeeded on that participant.

### 6.3 Phase order

```text
1. Read from balance
2. Prepare from      (primary)
3. Read to balance
4. Prepare to
5. Decide            (primary: commit only if both prepared, else abort)
6. Resolve to        (commit or abort)
7. Done
```

The from side is prepared first, so a commit decision always has escrow. The
to side is prepared only after the from side reports prepared, so an abort
decision never needs to worry about a to-side intent that could have been
prepared before the from side failed.

### 6.4 Prepare from (primary)

After `Get(from)` returns balance `B`:

```text
conditions: from found == B
            intent(from) absent
ops:        put from = B - amount
            put intent(from) = prepared(role=from, balanceBefore=B, ...)
```

The `B - amount` subtraction is validated by the read (`B >= amount`). If the
read shows insufficient funds, the coordinator does not attempt the debit; it
reads the from intent (`PhaseReadFromIntent`):

- absent → abort decision;
- `prepared` with the same descriptor → adopt it and continue to `Read to`;
- `aborted` or `committed` → recover; the intent status proves a durable
  decision exists.

If the prepare batch returns `StatusAborted`, its conditions failed, so nothing
was written. The coordinator reads the from intent:

- absent → abort decision (the scenario may start a new transfer with a new
  transfer ID);
- `prepared` with the same descriptor → adopt it and continue to `Read to`
  (defensive; KV dedup normally replays the recorded OK response instead);
- `aborted` or `committed` → recover rather than guess.

Every intent read is decoded and must match the descriptor exactly (client,
transfer, role, shards, account indices, amount); a mismatch is a protocol
error.

### 6.5 Prepare to

After `Get(to)` returns balance `C`:

```text
conditions: to found == C
            intent(to) absent
ops:        put intent(to) = prepared(role=to, balanceBefore=C, ...)
```

No money moves. The balance condition ensures the account exists and pins a
pre-commit value; the commit resolution re-reads the balance and CASes again,
so contention is always resolved at commit time.

If `Prepare to` aborts, nothing was written by that batch. The coordinator reads
the to intent:

- `prepared` with the same descriptor → adopt it and continue to the commit
  decision (defensive; KV dedup normally replays the recorded OK response);
- absent → restore the from escrow and abort;
- `aborted` or `committed` → recover; the intent status proves a durable
  decision exists, and recovery fails if it does not.

### 6.6 Commit decision (primary)

Only after both prepares report prepared:

```text
conditions: decision absent
            intent(from) == exact prepared intent bytes
            ledger absent
ops:        put decision = commit
            put intent(from) = committed
            put ledger = transferRecord(kind=two-phase, ...)
```

This single KV batch atomically records the durable decision, resolves the from
participant, and writes the audit ledger. There is no state in which the
decision is visible but the from escrow is unresolved.

If the batch returns `StatusAborted`, the coordinator reads the decision:

- `commit`: adopt it (a retry or a previous incarnation won);
- `abort`: impossible for the same transfer; fail the client;
- absent: read the from intent; if it is still prepared, retry the same
  decision; otherwise fail.

### 6.7 Abort decision (primary)

Abort is chosen when the from read shows insufficient funds or a prepare
definitively fails. A decision/resolve retry-budget exhaustion records an
error; it never silently turns a may-have-committed transaction into an abort.

**From intent prepared:**

```text
read current from balance B
conditions: decision absent
            intent(from) == exact prepared intent bytes
            from found == B
ops:        put decision = abort
            put from = B + amount
            put intent(from) = aborted
```

**From intent absent:**

```text
conditions: decision absent
            intent(from) absent
ops:        put decision = abort
```

The branch is known from the phase that entered the abort path: `restore` when
the from intent is prepared (the prepare-from succeeded or recovery read it),
`no restore` when it is absent (the from prepare never applied). If the restore
branch's balance condition fails, re-read and retry. If the no-restore branch's
absent condition fails, a prepare appeared unexpectedly; recover. No ledger is
written on abort.

### 6.8 Resolve to

**Commit:**

```text
read current to balance C
conditions: intent(to) == exact prepared intent bytes
            to found == C
ops:        put to = C + amount
            put intent(to) = committed
```

On a batch `StatusAborted`, read the to intent: `committed` → done;
`prepared` → re-read the balance and retry with a new command sequence;
`aborted` or absent → fail (a commit decision requires a prepared to side).

**Abort:**

```text
conditions: intent(to) == exact prepared intent bytes
ops:        put intent(to) = aborted
```

On a batch `StatusAborted`, read the to intent: `aborted` or absent → done;
`prepared` → retry; `committed` → fail.

Both resolution loops are bounded by the coordinator's resolve-attempt budget;
exhaustion records an error and the final check fails rather than looping
forever.

### 6.9 Coordinator state machine

`internal/txn.Coordinator` is a deterministic state machine with no timers and
no I/O. It emits the next `(shard, kv.Request)` and consumes the response. A
read-before-write step is always two phases: a `Get` phase followed by a
`Batch` phase.

```go
// Codec is the scenario-owned account encoding. It keeps account key naming
// and balance bytes out of internal/txn; the coordinator only calls it.
type Codec interface {
    EncodeBalance(uint64) []byte
    DecodeBalance([]byte) (uint64, bool)
    AccountKey(uint16) []byte
    AccountIndex([]byte) (uint16, bool)
}

// Options are in-memory test/coverage knobs; they are never encoded into a
// durable record.
type Options struct {
    // ForcedFromBalance, when non-zero, replaces the observed from balance in
    // the PrepareFrom CAS condition. The scenario sets this to ShardBankTotal+1
    // to force a deterministic CAS abort without moving money.
    ForcedFromBalance uint64
}

type Phase uint8
const (
    PhaseReadFrom Phase = iota + 1
    PhasePrepareFrom
    PhaseReadFromIntent
    PhaseReadTo
    PhasePrepareTo
    PhaseReadToIntent
    PhaseDecideCommit
    PhaseReadToForCommit
    PhaseResolveToCommit
    PhaseRestoreFrom
    PhaseDecideAbort
    PhaseResolveToAbort
    PhaseRecoverDecision
    PhaseRecoverFrom
    PhaseRecoverTo
    PhaseDone
)

type Result uint8
const (
    Pending Result = iota
    Committed
    Aborted
)

type Coordinator struct { /* descriptor, phase, pending request, balances, intents, decision, err */ }

func NewCoordinator(desc Descriptor, router *shard.Router, codec Codec) (*Coordinator, error)
func NewCoordinatorWithOptions(desc Descriptor, router *shard.Router, codec Codec, opts Options) (*Coordinator, error)
func NewRecoveringCoordinator(desc Descriptor, router *shard.Router, codec Codec) (*Coordinator, error)
func (c *Coordinator) Phase() Phase
func (c *Coordinator) Next(seq uint64) (shard.ShardID, kv.Request, bool, error)
func (c *Coordinator) Observe(from shard.ShardID, resp kv.Response) error
func (c *Coordinator) Result() Result
func (c *Coordinator) Err() error
```

`Next` sets `ClientID = desc.Client` and `Seq = seq`, records the pending
`(shard, seq, payload)`, and returns `ok=false` at `PhaseDone`. It returns an
error if a request is still pending. The caller owns the command-sequence
counter and resends the identical payload/sequence on a lost response without
calling `Next` again.

`Observe(from, resp)` validates that `from`, `resp.ClientID`, and `resp.Seq`
match the pending request. It accepts at most one definitive response per
pending request; a late duplicate is ignored by the client before it reaches
`Observe`. `StatusNotLeader` and `StatusRetry` are handled by the client
transport and are not passed to `Observe`. On `StatusOK`/`StatusAborted`,
`Observe` applies the transition below and clears the pending request. On
`StatusError`, it records the first error and stops.

Normal phases:

| Phase | Request | Transition |
|-------|---------|------------|
| `PhaseReadFrom` | `Get(from)` | store `B`; sufficient → `PhasePrepareFrom`; insufficient → `PhaseReadFromIntent` (another transfer may have drained it; a prior attempt may have escrowed) |
| `PhasePrepareFrom` | batch debit+intent | OK → `PhaseReadTo`; aborted → `PhaseReadFromIntent` |
| `PhaseReadFromIntent` | `Get(from intent)` | absent → `PhaseDecideAbort`; prepared → `PhaseReadTo`; aborted/committed → `PhaseRecoverDecision` |
| `PhaseReadTo` | `Get(to)` | store `C` → `PhasePrepareTo` |
| `PhasePrepareTo` | batch intent | OK → `PhaseDecideCommit`; aborted → `PhaseReadToIntent` |
| `PhaseReadToIntent` (no decision) | `Get(to intent)` | prepared → `PhaseDecideCommit`; aborted/committed → `PhaseRecoverDecision`; absent → `PhaseRestoreFrom` |
| `PhaseReadToIntent` (abort decision) | `Get(to intent)` | prepared → `PhaseResolveToAbort`; aborted/absent → `PhaseDone`; committed → error |
| `PhaseReadToIntent` (commit decision) | `Get(to intent)` | prepared → `PhaseReadToForCommit`; committed → `PhaseDone`; absent/aborted → error |
| `PhaseDecideCommit` | batch decision+from-commit+ledger | OK → `PhaseReadToForCommit`; aborted → `PhaseRecoverDecision` with a bounded retry budget |
| `PhaseReadToForCommit` | `Get(to)` | store current `C` → `PhaseResolveToCommit` |
| `PhaseResolveToCommit` | batch credit+to-commit | OK → `PhaseDone`; aborted → `PhaseReadToIntent` (commit decision) |
| `PhaseRestoreFrom` | `Get(from)` | store current `B` → `PhaseDecideAbort(restore)` |
| `PhaseDecideAbort` | batch decision+(restore) | OK → `PhaseReadToIntent` (abort decision); aborted → `PhaseRestoreFrom` (restore) or `PhaseRecoverDecision` (no restore) |
| `PhaseResolveToAbort` | batch to-abort | OK/absent/aborted → `PhaseDone`; committed → error |

Recovery phases (a fresh `NewRecoveringCoordinator` starts at
`PhaseRecoverDecision`):

| Phase | Request | Transition |
|-------|---------|------------|
| `PhaseRecoverDecision` | `Get(decision)` | store decision (commit/abort/absent); → `PhaseRecoverFrom` |
| `PhaseRecoverFrom` | `Get(from intent)` | store from intent bytes/status; → `PhaseRecoverTo` |
| `PhaseRecoverTo` | `Get(to intent)` | store to intent bytes/status; dispatch below |

Dispatch after both intents are read:

- decision `commit`: from must be `committed`. To `prepared` →
  `PhaseReadToForCommit`; to `committed` → `PhaseDone`; anything else is an
  error.
- decision `abort`: from must be `aborted` (escrow restored) or absent (no
  escrow). To `prepared` → `PhaseResolveToAbort`; to `aborted` or absent →
  `PhaseDone`; to `committed` is an error.
- no decision: from `prepared` + to `prepared` → `PhaseDecideCommit`; from
  `prepared` + to absent → `PhaseRestoreFrom`; from absent + to absent →
  `PhaseDecideAbort`; every other combination is an error.

`Next` may advance through no-request transitions before emitting the next
request. Whenever a phase reads an intent and adopts it, it stores the raw
value and uses those exact bytes in later conditions. Repeated decision-batch
conflicts without a durable decision are bounded; once the retry budget is
exhausted, the coordinator records an error and the final check fails rather
than looping forever.

The recovery path reads the decision first, then the intents, before writing
anything. A commit decision resolves the to side; an abort decision confirms
the from side is resolved and aborts any to intent; no decision resumes at the
correct prepare/decide phase. This is the crash-recovery path for a fresh
coordinator and the unit-test foundation for every crash window.

The coordinator is deterministic: phases advance in a fixed order, participant
order is always from then to, and no map iteration affects behavior.
`Result` reports `Aborted` only after the abort decision is durable and the to
side is resolved or absent; it reports `Committed` only after the to side is
credited (or already committed).

### 6.10 Client transport, sequences, and retries

The scenario client owns one outstanding request. Its rules mirror Stage 4:

- `nextCommandSeq` increments once per new KV request; a retry reuses the exact
  payload and sequence.
- `nextTransferID` increments once per logical transfer; the descriptor uses
  that ID for the entire transaction, including all phases and recovery.
- `StatusNotLeader` and `StatusRetry`: update the leader hint and retry the
  same payload after 10–20 ticks.
- Timeout: retry the same payload after 20–40 ticks.
- `StatusOK`/`StatusAborted`: feed the response to the coordinator. If it emits
  another request, assign a new command sequence and send it.
- `StatusError`: record the first error and stop; the final check fails.
- The client never starts a new logical operation while one is pending.
- Clients stop issuing new operations at `ShardBankClientStop`; an outstanding
  transaction keeps retrying the current phase until it gets a definitive
  response or the final check fails.

The client tracks a leader hint and term per shard, not a single global leader.
A shard's `Response.LeaderID` is used only for that shard. If the hint is zero,
the client chooses a replica from that shard's sorted node list with
`sim.IntRange`; a `StatusNotLeader` response with a non-zero `LeaderID` updates
the hint, and a zero hint advances to the next replica deterministically. A
client accepts at most one response per pending `(shard, ClientID, Seq)`; late
or duplicate responses are ignored. A timer scheduled for a request is ignored
if the request has already been answered. This mirrors the Stage 4
`bankClient` retry discipline, extended to multiple independent shard leaders.

### 6.11 Ledger and duplicate prevention

- A direct transfer writes `ledger/<shard>/...` in its single CAS batch.
- A 2PC commit writes the same ledger format in the decision batch.
- An abort never writes a ledger.
- The ledger key is unique per `(client, transfer)`.
- A duplicate direct submission with the same sequence is served by KV dedup;
  a new sequence with the same ledger key fails the absent condition and
  returns `StatusAborted` without moving money.
- A duplicate 2PC decision is prevented by the absent-decision condition and by
  KV dedup for retries. A recovered coordinator reads the decision before
  writing anything.

---

## 7. Failure semantics

### 7.1 Crash windows

| Crash point | Durable state | Recovery |
|-------------|---------------|----------|
| Before prepare-from sync | nothing | retry prepare |
| After prepare-from sync, before response | from intent prepared, from debited | retry; dedup returns OK, or read/adopt |
| After prepare-to sync, before response | both intents prepared | retry; dedup returns OK, or read/adopt |
| During commit decision sync | either nothing or decision+from-resolved+ledger | read decision; retry or adopt |
| After commit decision, before to commit | decision commit, from committed, to prepared | fresh recovering coordinator; resolve to commit |
| During to commit sync | either prepared or committed | read intent; retry or done |
| During abort decision sync | either nothing or decision+from-restored+from-aborted | read decision; retry or adopt |
| After abort decision, before to abort | decision abort, from aborted, to prepared | fresh recovering coordinator; resolve to abort |
| During to abort sync | either prepared or aborted | read intent; retry or done |

A crash never produces a participant with `committed` status and no commit
decision, or `aborted` status and no abort decision. The decision batch and the
from resolution are one atomic KV/storage batch.

### 7.2 Partitions

Each shard is independent. A cross-shard transaction can prepare one shard and
then block on the other; that is expected. It cannot commit partially because
the commit decision requires both prepares to have returned prepared. If the
from shard loses quorum after preparing, the to intent remains prepared and no
decision exists; on heal, the client retries and writes the decision. If the to
shard loses quorum after the commit decision, the from side is committed and the
to intent remains prepared; on heal, the client resolves the to side. No
participant unilaterally aborts a prepared intent, so a partition cannot create
a split decision.

### 7.3 Blocking is correct

If the coordinator/client disappears after prepare and before decision, the
prepared intents remain. This is classic 2PC blocking: the money is safe, but
the transaction is unresolved. The scenario guarantees liveness because
clients keep retrying; unit tests explicitly exercise recovery. The final check
fails if any prepared intent remains, so a coordinator that silently stops is
caught.

A client crash is modeled as a fresh coordinator given the same transaction
descriptor. The scenario itself never crashes clients; persisting a client's
transfer counter across a real client restart is out of scope. There is no
global intent scan: orphaned intents are a liveness failure reported at the
final check, not a reason to abort them silently.

### 7.4 Recovery and idempotence

- The transfer ID is stable across every phase and every retry.
- Every command has a stable `(ClientID, Seq)` and byte-identical payload on
  retry.
- KV dedup returns the first result for duplicate applies.
- A fresh coordinator reads the decision and intents before writing anything.
- Intent status transitions are guarded by exact prepared-value conditions.
- Decision writes are guarded by decision-absent and prepared-intent
  conditions.
- Ledger writes are in the same batch as the direct transfer or commit
  decision.

### 7.5 Proof sketch

- **Atomicity:** The from participant is resolved in the same batch that makes
  the decision durable. The to participant applies only after the coordinator
  has read/observed that durable decision. An abort decision restores the from
  escrow and is also the only path that allows an abort resolution. Therefore
  no transaction has one committed and one aborted participant.
- **Conservation:** `Prepare(from)` moves money from an account to the from
  intent; the commit decision moves it from the from intent to "in transit";
  the to resolution moves it to the to account; abort moves it back. Every
  transition is one atomic batch. The invariant tracks exactly one of those
  locations at every step.
- **No double apply:** The transfer ID is unique per client, the decision key is
  unique, the ledger key is unique, and every participant transition is
  conditional on the exact prepared intent. Duplicate commands either hit KV
  dedup or fail a condition without repeating the mutation.
- **No negative balance:** The from prepare and direct transfer conditions
  require the exact observed balance and `amount <= balance`. Concurrent
  changes cause a CAS abort, never an underflow.
- **Liveness under healing:** Each shard makes progress when a majority is
  connected. The chaos driver heals and restarts all nodes before finalization.
  Clients retry indefinitely until a definitive result. No lock is held across
  phases, so there is no deadlock.

---

## 8. Scenario: `shard-bank`

### 8.1 Constants

```go
const (
    ShardBankScenario      = "shard-bank"
    ShardBankReplicas      = 5
    ShardBankDefaultShards = 3
    ShardBankClientCount   = 4
    ShardBankAccountCount  = 100
    ShardBankInitialBalance = 1000
    ShardBankTotal          = 100000

    ShardBankChaosStart  = sim.Tick(120)
    ShardBankChaosEnd    = sim.Tick(340)
    ShardBankClientStop  = sim.Tick(470)
    ShardBankFinalize    = sim.Tick(520)
    ShardBankFinalCheck  = sim.Tick(650)
    DefaultShardBankEnd  = sim.Tick(700)
)
```

Why these timings: 15 server nodes and multi-phase transactions need longer than
the five-node bank. Chaos runs for 220 ticks; clients keep working for 130 ticks
after chaos ends; finalization heals/restarts at 520; the final check has 130
ticks to resolve prepared intents and drain storage; 50 ticks of buffer remain.
Clients still stop issuing new operations at 470. If stress evidence shows a
specific seed needs a longer drain, the fix follows the Stage 4 `S4-005`
pattern: extend the check/end window with a regression test and regenerate the
golden trace.

### 8.2 Topology and genesis

```go
func NewShardBank(cfg sim.Config, shards int, end sim.Tick) (*sim.Sim, error)
func NewShardBankScenario(cfg sim.Config, shards int, end sim.Tick) (*ShardBankRun, error)
```

Both reject `shards < 2 || shards > 4` and an end tick before the final check.

- Node add order is deterministic: shard 0 replicas 0–4, shard 1 replicas 0–4,
  and so on, then clients 21–24.
- Server IDs: `shard.ShardNode(id, replica)` for the configured shard count.
- Client IDs: 21, 22, 23, 24.
- `kv.Config` per replica: the Stage 4 bank storage config
  (`FlushEntries=16`, `FlushBytes=2048`, `WALSegmentBytes=4096`,
  `CompactionThreshold=4`), Raft `3/12/24/64`, `TrackApplied=true`.
- Per-shard `InitialState` from `shard.Genesis` with its routed accounts.
- `ObserveApply` uses a **per-shard** `raft.ApplyRecorder`; each recorder is
  created with exactly that shard's five node IDs.
- `ObserveResponse` feeds the shared scenario progress.
- Raft invariants are registered **per shard**, with fresh instances wrapped in
  the existing `namedInvariant` helper and shard-suffixed names:
  `raft.election-safety[shard=N]`, `raft.log-matching[shard=N]`,
  `raft.state-machine-safety[shard=N]`, `raft.commit-durability[shard=N]`.
  Terms and log indices are independent across groups, so sharing one
  `ApplyRecorder` or one invariant instance across shards would be wrong.
- Storage invariants are registered **per node**:
  `storage.metadata[node]` and `storage.checksums[node]`.
- `kv.applied`, `kv.pipeline`, and `kv.dedup` are registered once; they iterate
  all live KV nodes and are per-node checks, so independent shard indices are
  safe. They must not be duplicated per shard.

### 8.3 Workload

Each client has one logical operation outstanding at a time. Before starting,
the scenario builds one **sorted account slice per shard** from `shard.Genesis`
and never iterates a map to choose an account. Operation mix:

- **40% cross-shard transfer (2PC):** choose two distinct shards, one account
  from each shard's sorted list. 50% of pairs use the hot set
  `acct/000`..`acct/009` (filtered per shard) for contention; 50% are uniform.
  Amount: 90% in `1..250`, 10% in `500..1500` to force insufficient-funds and
  abort cases.
- **35% same-shard transfer (direct CAS):** choose one shard, two distinct
  accounts from its sorted list, same amount distribution. Read both balances,
  then submit the direct CAS batch.
- **15% direct notes:** `Put`, `Get`, or `Delete` on
  `note/<shard>/<client>/<n>`. These exercise the direct `Put`/`Get`/`Delete`
  API and never affect money.
- **10% account read:** `Get` an account from a chosen shard's sorted list.

Transfer algorithm (both paths):

1. Pick `from`, `to`, amount.
2. Read `from`; decode the balance. If `balance < amount`, count
   `insufficient`, release the logical transfer, and choose another after a
   short delay.
3. Read `to`; decode the balance.
4. Same shard: build the ledger value with `txn.EncodeLedger(kind=direct)` and
   submit the direct CAS batch. On `StatusAborted`, count `casAborts`, re-read
   both balances, and retry the same transfer (same ledger key) with new
   command sequences up to 8 attempts; then give up and choose another pair.
5. Cross-shard: build a `txn.Descriptor` with the next transfer ID and run the
   coordinator state machine. The coordinator owns all phase reads/writes;
   the client only transports requests and feeds definitive responses.
6. On a definitive success, record the transfer (kind, client, transfer ID,
   from/to shards and indices, amount, ledger key) exactly once and schedule
   the next operation after 8–20 ticks.
7. On `StatusNotLeader`/`StatusRetry` or timeout, retry the identical payload
   with the same sequence; never allocate a new sequence for a retry.

For deterministic 2PC abort coverage, 1 in 20 cross-shard transfers constructs
the coordinator with `Options.ForcedFromBalance = ShardBankTotal + 1` when the
read balance is sufficient. The prepare-from CAS condition becomes an
impossible value (`100001`), so the batch aborts before writing any intent; the
coordinator then writes an abort decision. This models a lost CAS race,
never moves money, and is counted as `forcedCasAborts`. It is a coverage knob,
not a hidden correctness rule.

### 8.4 Chaos driver

From 120 to 340, one action every 20–50 ticks:

- force one early crash of a random replica and auto-restart it after 50–70
  ticks, so every seed (including seed 42) exercises a restart and recovery;
- crash a replica, never leaving two down replicas in one shard together with
  a partition that leaves fewer than three connected replicas;
- restart a down replica;
- isolate a single replica with `sim.Isolate`;
- partition one shard's five replicas 2/3 with `sim.Partition(groupA, groupB)`,
  leaving intra-shard links within each group; the 3-replica side can retain
  quorum while the 2-replica side cannot;
- isolate one entire shard from clients and every other shard by partitioning
  `shardNodes` against `outsideNodes`, leaving all five intra-shard links
  intact; this forces cross-shard transactions to block and recover;
- heal all with `sim.HealAll`;
- set drop permille to 50–250;
- set latency to 1–8;
- restore drop/latency.

At most one partition or shard-isolation is active at a time; the driver tracks
its expiry and heals it before injecting another fault. Before any crash it
counts live replicas per shard and refuses an action that would leave a shard
without three live, mutually connected replicas. The driver inspects live KV
views (preferring a ready leader, §9.6) before crashing. If any shard has a
prepared intent, it
prefers crashing the **from shard's leader**, biasing seeds toward the
prepare/decision crash windows. It records `txnWindowCrashes` and
`preparedObserved`. All choices use `sim.Intn`/`IntRange` in event order.

The driver stops injecting new faults 50 ticks before `ShardBankChaosEnd`,
heals all partitions, restores drop 0 and latency 1–3, and restarts every down
node. It never leaves a shard with fewer than three live, connected replicas.

### 8.5 Finalization and final check

At 520: heal all, drop 0, latency 1–3, restart every down node.

At 650:

1. Every replica in every shard is up, storage/genesis/Raft ready, caught up,
   not recovering, fully applied and durable
   (`RaftApplied == Raft.CommitIndex == Raft.LastLogIndex`,
   `DurableIndex == StorageApplied == RaftApplied`), with no queued applies or
   pending responses.
2. Exactly one leader per shard.
3. All five replicas in a shard have equal `LogicalHash`, `DurableHash`, and
   watermarks. `DurableHash` is the sorted user-state hash of
   `StorageView().KV`, computed the same way as Stage 4's `bankUserHash`.
4. No prepared intents and no unresolved decisions anywhere; resolved intents
   and decisions may remain as audit records.
5. Every decision's participants are resolved consistently; every intent has a
   matching decision or is absent.
6. Account conservation on every replica: sum = 100,000, every balance in
   `0..100000`, no negative/overflowed values.
7. Ledger replay across all shards matches the client-observed successful
   transfers exactly; every recorded ledger key appears once; no extra ledger.
8. The client recorder counts each successful transfer once; no double-applied
   `(client, transfer)`.
9. Every client is idle and `Progress.Err()` is nil.
10. Coverage: at least one direct transfer, one cross-shard commit, one 2PC
    abort decision, one prepare/commit/abort phase, and one restart/crash.
11. History is non-empty. The trace/state hash comparison to the golden trace
    happens in `TestShardBankGoldenTraceSeed42`, not inside the running
    simulation.

---

## 9. Invariants

### 9.1 Reused per-shard invariants

Per shard, register fresh instances (wrapped with `namedInvariant` so failures
name the shard):

- `raft.election-safety[shard=N]`
- `raft.log-matching[shard=N]`
- `raft.state-machine-safety[shard=N]`
- `raft.commit-durability[shard=N]`
- `storage.metadata[node]` (per node)
- `storage.checksums[node]` (per node)

The Raft invariants are **per group** because terms and log indices are
independent across shards. Each shard gets its own `raft.ApplyRecorder` created
with exactly that shard's five node IDs. `kv.applied`, `kv.pipeline`, and
`kv.dedup` are registered once and iterate all KV nodes; their state is per node
and does not compare indices across shards.

### 9.2 `shard.conservation`

Registered once. On every step, gather the ready leader for each shard (§9.6)
and compute:

```text
accounts = sum of all acct/* balances
escrow   = sum of from-intent amounts with status prepared and no decision
transit  = sum of committed-decision amounts whose participants are not all
           committed
total    = accounts + escrow + transit
```

Rules:

- `total == 100,000` exactly.
- Every balance is a valid 8-byte value in `0..100000`; a negative/overflowed
  encoding is rejected by the upper bound.
- A from-intent with status prepared and an abort/commit decision is a
  protocol error.
- A to intent may be prepared only if the from intent is prepared or committed.
- A committed decision for which all participant intents are committed
  contributes 0; the to intent must be committed and a matching ledger must
  exist. A missing or duplicated destination credit makes `total` wrong, so the
  exact sum check catches it.
- An abort decision contributes 0; the from escrow must be restored. A missing
  restore makes `total` wrong.
- Resolved intents and decisions remain as audit records and contribute 0.
- No decision references an unknown shard or out-of-range account.
- Caching: per-node summaries are keyed by
  `(shard, incarnation, RaftApplied, DurableIndex)` so an unchanged ready leader
  is not rescanned on every event.
- If any shard has no ready leader, skip this step; the final check requires
  every shard ready and every replica converged.

### 9.3 `txn.atomicity`

Checks the safety rules on the ready-leader cut whenever every shard has a
ready leader; skips the step otherwise. The final check re-runs the same rules
strictly after all replicas converge.

- If any participant intent is `committed`, a decision key exists and is
  `commit`.
- If any participant intent is `aborted`, a decision key exists and is
  `abort`.
- A to intent may be prepared only if the from intent is prepared or
  committed; a to intent without a from intent is a protocol error.
- A decision is `commit` only if the from intent is `committed` and the to
  intent is `prepared` or `committed`; it is never `aborted` or absent.
- A decision is `abort` only if the from intent is `aborted` or absent; the to
  intent may be `prepared`, `aborted`, or absent, but never `committed`.
- No intent has `prepared` status from `ShardBankFinalCheck` onward. Before
  that tick, a prepared intent is an allowed in-flight state.
- A decision's descriptor (client, transfer, shards, accounts, amount) matches
  every participant intent. A from intent's account index routes to
  `fromShard`; a to intent's `to` index routes to `toShard`.
- A decision key exists only on the from shard; a to intent exists only on the
  to shard.
- A decision is immutable: once observed, the same `(client, transfer)` and
  the same key must never hold a different value. Track observed decisions by
  `(client, transfer)` and by full key.

### 9.4 `txn.records`

Validates every protocol record seen in the ready-leader views, and replays
every node's `AppliedLog` against a per-node model:

- CRC, version, role/status/decision/kind, shard/account bounds, non-zero
  client/transfer/amount.
- Intent role matches the shard: a from intent is on `fromShard`, a to intent on
  `toShard`; the key and record agree on shard/client/transfer.
- Decision is on `fromShard`; the key and record agree.
- Ledger is on the primary shard and matches a committed decision or a direct
  transfer; the key and record agree on shard/client/transfer.
- No duplicate `(client, transfer)` ledger records; no ledger with an abort
  decision; every committed decision has exactly one ledger entry; every
  direct success has exactly one ledger entry.
- No `(client, transfer)` is used for two different descriptors.
- Apply-order model: for every non-duplicate apply record with
  `Response.Status == StatusOK`, verify the exact mutation against the request's
  conditions and ops (failed batches mutate nothing and are skipped):
  - prepare-from: from value is `intent.balanceBefore - amount`, intent is
    `prepared`;
  - prepare-to: no account mutation, intent is `prepared`;
  - commit decision: decision is `commit`, from intent becomes `committed`,
    ledger kind is `two-phase`, no account mutation;
  - abort decision with escrow: from value is `pre-batch balance + amount`,
    from intent becomes `aborted`, decision is `abort`, no ledger;
  - abort decision without escrow: decision is `abort`, no account mutation,
    no ledger;
  - resolve-to commit: to value is `pre-batch balance + amount`, to intent
    becomes `committed`;
  - resolve-to abort: to intent becomes `aborted`, no account mutation;
  - direct transfer: from value is `fromBalance - amount`, to value is
    `toBalance + amount`, ledger kind is `direct`.
- Duplicate applies (`AppliedCommand.Duplicate`) and Raft no-op index gaps
  mutate nothing and are skipped by the apply-order model.
- The model is per node and per incarnation: a restart re-seeds it from durable
  storage and replays only later applied indices, mirroring Stage 4's ledger
  invariant.

### 9.5 `shard.progress`

Tracks deterministic coverage counters and the first client/protocol error:

- crashes, restarts, isolations, partitions, heals, drop/latency changes;
- `txnWindowCrashes`, `preparedObserved`, `decisionObserved`;
- direct transfers, cross-shard transfers, prepares from/to, commits, aborts,
  resolves;
- retries, not-leader, retry responses, insufficient, cas aborts, forced cas
  aborts, completed operations, leaders seen, dedup hits;
- per-shard max term/applied.

The coverage test requires every category to be non-zero across the default
50-seed sweep.

### 9.6 Ready-leader selection

For each shard, the global invariants use the live KV node that satisfies all of:

1. `StorageReady && GenesisDone && RaftReady && CaughtUp`;
2. `Raft.Role == raft.Leader` and not recovering;
3. `Raft.LastApplied == Raft.CommitIndex == Raft.LastLogIndex`;
4. `DurableIndex == RaftApplied == StorageApplied`, not storage-busy;
5. no queued applies and no pending responses.

This is a deterministic, causally consistent cut because the leader's log
contains every previously committed entry, and condition 3 proves the leader has
committed and applied all of them. Conditions 4–5 prove the visible state is
durable, not just an in-memory apply. Highest-`RaftApplied` selection is not
sound here: the replica that applied a record may be down, and the remaining
replicas may not have applied it yet. Skipping while a shard has an uncommitted
tail is deliberate; it avoids exactly that election window.

If any shard has no ready leader (during boot, recovery, election, or while
applying a backlog), the global invariants skip that step; the final check
requires every shard ready.

For the chaos driver's crash heuristic only, any live replica may be inspected;
a missed prepared intent only reduces the bias, never soundness.

### 9.7 Negative invariant tests

Inject corrupted or hand-built views, not broken production nodes:

- lose one rupee from an account → `shard.conservation` fails;
- set one balance negative → `shard.conservation` fails;
- prepare an intent without a matching debit → conservation fails;
- commit a decision without a from commit → atomicity fails;
- commit one participant and abort the other → atomicity fails;
- duplicate a ledger key or double-credit a destination → ledger/atomicity
  fails;
- leave a prepared intent at the final check → atomicity fails;
- change a decision value after it was observed → atomicity fails.

These mirror the Stage 4 negative-invariant style and prove each checker can
actually fail.

### 9.8 Final checks

The final check runs on the leader of each shard and additionally scans every
replica:

- all replicas in a shard are fully applied (`RaftApplied == CommitIndex ==
  LastLogIndex`) and converged;
- account conservation on **every replica** (no in-flight remains);
- every replica's logical hash equals its shard leader's logical hash and
  every replica's durable hash equals its shard leader's durable hash;
- no prepared intents, no unresolved decisions;
- ledger replay matches the transfer recorder exactly;
- all clients idle, progress error nil, coverage satisfied.

---

## 10. Determinism, traces, and hashes

- `sim.Config.Scenario = "shard-bank"`; `sim.Version` remains 1.
- The router and coordinator use no PRNG. Chaos and clients draw from
  `sim.Env` in event order.
- All map traversals that affect tracing, encoding, invariants, or hashes are
  sorted.
- The golden trace is `testdata/stage5/shard-bank-seed-42.trace` at 3 shards
  and 700 ticks.
- Tests assert same-seed byte-identical traces, equal trace/state hashes,
  interleaved `RunUntil` equality, prefix independence, different-seed
  divergence, and cross-process `simctl` equality.
- `-count=5` determinism runs cover `internal/shard`, `internal/txn`, and the
  scenario's same-seed/golden tests.
- Existing Stage 1–4 golden traces and hashes must remain unchanged. The
  baseline hashes are:

| Stage | Scenario | Trace hash | State hash |
|------:|----------|------------|------------|
| 1 | `ping` (500t) | `25895005889e1714` | `c38a6906689885f9` |
| 2 | `raft` (400t) | `d0231d34f3d5870d` | `e5b1a3046e6add4a` |
| 3 | `storage` (400t) | `7408c83218679e48` | `19a13003900a08ad` |
| 4 | `kv` (500t) | `6e1a39393d9167d4` | `cf4423f5d68ce7bd` |
| 4 | `bank` (650t) | `c56c42537569efd6` | `71547587871f5673` |

The Stage 5 golden hash is recorded in the README only after the 5C
implementation is verified.

---

## 11. CLI and Makefile

`cmd/simctl`:

```sh
go run ./cmd/simctl -seed 42 -scenario shard-bank -shards 3 -ticks 700 -trace
```

- `-scenario shard-bank` is added to the known-scenario switch.
- `-shards N` is a new integer flag (default 3, valid 2–4). It is only used by
  `shard-bank`; other scenarios ignore it.
- The run summary remains the existing three lines; node count reflects the
  topology, and the trace header lists all node IDs.

Makefile additions:

```make
SIM_SHARDS ?= 3

sim-shard-bank:
	$(GO) run ./cmd/simctl -seed 1 -scenario shard-bank -shards $(SIM_SHARDS) -ticks 700 -trace

stress-shard-bank:
	@pids=""; \
	for i in $$(seq 0 $$(($(SHARDS)-1))); do \
		start=$$((i*$(SEEDS)/$(SHARDS)+1)); \
		end=$$(((i+1)*$(SEEDS)/$(SHARDS))); \
		count=$$((end-start+1)); \
		[ $$count -le 0 ] && continue; \
		$(GO) test ./internal/scenarios -run TestShardBankMultiSeed -count=1 \
			-timeout 240m -args -shard-bank-seeds=$$count -shard-bank-seed-start=$$start & \
		pids="$$pids $$!"; \
	done; \
	fail=0; \
	for p in $$pids; do wait $$p || fail=1; done; \
	exit $$fail

golden-stage5:
	$(GO) test ./internal/scenarios -run TestShardBankGoldenTraceSeed42 -update
```

`SHARDS` remains the number of parallel test processes; `SIM_SHARDS` is the
scenario topology. The stress test cycles 2/3/4 by seed unless a focused test
passes an explicit count. Add `sim-shard-bank`, `stress-shard-bank`, and
`golden-stage5` to `.PHONY`.

---

## 12. Test plan

### 12.1 Unit tests

`internal/shard`:

- `TestRouterCounts`: 2, 3, 4 shards; exact node map; unique IDs; sorted order;
  client IDs disjoint.
- `TestRouterAccountDistribution`: 100 accounts; expected 50/50, 31/35/34,
  25/25/25/25; every key maps to exactly one shard.
- `TestRouterReservedKeys`: valid/invalid `txn/`, `ledger/`, `note/` forms;
  out-of-range digits; `0x00` rejection; reserved prefix rejection for direct
  clients; long keys.
- `TestDirectPutGetDelete`: request kinds, ops, keys, values; `txn/` and
  `ledger/` keys rejected.
- `TestDirectTransferSameShard`: conditions, ops, ledger key/value, insufficient
  amount, same-key rejection, invalid ledger key, cross-shard `ok=false`.
- `TestGenesisPartition`: all accounts appear exactly once; the sorted
  per-shard key sets match the routed input; no empty shard for 100 accounts.

`internal/txn`:

- `TestCodecRoundTrip`: intent/decision/ledger records; CRC; every field.
- `TestCodecRejectsCorruption`: version, role, status, shard, account, client,
  transfer, amount, ledger CRC.
- `TestCodecKeyRecordConsistency`: key/record client, transfer, shard, and
  account-routing mismatches rejected.
- `TestNewDescriptor`: same-shard rejection, wrong routing, zero values,
  non-canonical account key, protocol key rejection.
- `TestCoordinatorCommit`: full happy path; exact request shapes.
- `TestCoordinatorAbortInsufficient`: no prepare; abort decision; no ledger.
- `TestCoordinatorAbortCAS`: prepare-from CAS abort; abort decision; no money
  moved.
- `TestCoordinatorForcedAbort`: `ForcedFromBalance` makes the prepare CAS fail
  deterministically; abort decision; no intent and no money moved.
- `TestCoordinatorRecoveryAfterPrepareFrom`: fresh coordinator resumes.
- `TestCoordinatorRecoveryAfterPrepare`: fresh coordinator completes commit.
- `TestCoordinatorRecoveryAfterDecision`: fresh coordinator resolves to.
- `TestCoordinatorAbortRecovery`: abort decision durable; fresh coordinator
  restores/aborts.
- `TestCoordinatorLostResponse`: identical retry, no double apply.
- `TestCoordinatorDecisionImmutable`: conflicting decision rejected.
- `TestCoordinatorPartition`: no progress without both shards; complete after
  heal.

The in-memory backend implements KV condition/batch semantics, durable dedup,
crash points before/after apply, and a deterministic drop/partition mode. It
never uses real time or goroutines.

### 12.2 Scenario tests

- `TestShardBankSameSeedProducesIdenticalTrace`
- `TestShardBankInterleaved`
- `TestShardBankDifferentSeedsDiffer`
- `TestShardBankGoldenTraceSeed42`
- `TestShardBankSameSeedAcrossProcesses`
- `TestShardBankReplayPrefixIndependentOfEnd`
- `TestShardBankFinalState`
- `TestShardBankMultiSeed` (`-shard-bank-seeds` default 50,
  `-shard-bank-seed-start` default 1)
- `TestShardBankChaosCoverage`
- `TestShardBankTopologyCoverage` (2, 3, 4 explicitly)
- `TestShardBankDirectAndCrossShard` (5B, no full chaos)
- `TestShardBankCrossShardCommit` (5B)
- `TestShardBankCrossShardAbort` (5B)
- `TestShardBankAtomicityInvariant` (5B, split-decision negative case)
- `TestShardBankRecovery` (5B, fresh coordinator after a durable decision)
- `TestShardBankCrossShardCoverage` (5C, commits and aborts)
- `TestShardBankNoPreparedAtFinalCheck`
- `TestShardBankConservationInvariant` / negative cases
- `TestShardBankTxnRecordsInvariant` / negative cases
- Regression tests for every `S5-00N` seed discovered during stress.

### 12.3 Stress

`make stress-shard-bank SEEDS=10000 SHARDS=8` runs 10,000 seeds with
deterministic topology cycling. The expected wall time is longer than the
Stage 4 bank because there are 15 server nodes and multi-phase transactions;
the target is 240 minutes with 8 parallel processes. If the measured time is
materially worse, the plan is amended with the measured evidence before the
5C gate, not silently reduced.

### 12.4 Compatibility

Before the 5C gate:

- all Stage 1–4 unit, golden, determinism, Porcupine, and multi-seed tests pass;
- `go test ./... -count=1`, `go test -race ./... -count=1`, `go vet ./...`,
  `gofmt -l .` are clean;
- `internal/sim` has no import of `internal/shard` or `internal/txn`;
- `internal/kv` has no import of `internal/shard` or `internal/txn`;
- no new production dependency; Porcupine remains test-only.

---

## 13. Sub-phase plan and gates

### 13.1 Stage 5A — Shard topology, router, and direct operations

Deliverables:

- `internal/shard` router, topology, config map, genesis partition.
- Direct `Put`/`Get`/`Delete`/same-shard `Transfer` request builders.
- Static import-layering and forbidden-API guards extended to
  `internal/shard`.
- Unit tests for 2/3/4 shards, routing, genesis, direct operations.
- A small direct-operation integration test on a 2-shard topology (no chaos).

5A gate:

```sh
gofmt -l internal/sim internal/raft internal/storage internal/kv internal/shard internal/scenarios cmd/simctl
go test ./internal/sim ./internal/raft ./internal/storage ./internal/kv ./internal/shard -count=5
go test ./...
go test -race ./...
go vet ./...
```

No 5A code is accepted until the router is deterministic for every supported
topology and direct transfers are atomic under CAS contention.

**5A status (2026-12-13): complete.** `internal/shard` router, topology,
genesis, and direct request builders are implemented with unit tests for 2/3/4
shards and a no-chaos direct-operation integration test on a two-shard
topology. All 5A gate commands pass.

### 13.2 Stage 5B — Two-phase commit and cross-shard transfers

Deliverables:

- `internal/txn` records, codec, coordinator state machine, recovery.
- Scenario-side `txn.atomicity` and `txn.records` invariants and negative tests.
- `shard-bank` scenario skeleton with both direct and 2PC transfers, without
  full chaos first.
- Per-shard Raft/storage invariant registration plus the global KV invariants.
- Static import-layering and forbidden-API guards extended to `internal/txn`.
- Unit tests for every crash window and partition case.

5B gate:

```sh
gofmt -l internal/sim internal/raft internal/storage internal/kv internal/shard internal/txn internal/scenarios cmd/simctl
go test ./internal/shard ./internal/txn -count=5
go test ./internal/scenarios -run 'TestShardBank(DirectAndCrossShard|CrossShardCommit|CrossShardAbort|Atomicity|Recovery|TxnRecords)' -count=5
go test ./...
go test -race ./...
go vet ./...
```

The gate requires a real commit path, a real abort path, and a fresh-coordinator
recovery path. A checker that never rejects a split decision is not sufficient.

### 13.3 Stage 5C — Full chaos, golden trace, and stress

Deliverables:

- Full chaos driver, finalizer, final check.
- `shard.conservation`, `shard.progress`, ledger/recorder checks.
- CLI `-scenario shard-bank -shards N`.
- Golden trace `testdata/stage5/shard-bank-seed-42.trace`.
- Makefile `sim-shard-bank`, `stress-shard-bank`, `golden-stage5`.
- 10,000-seed stress run, `-count=5` determinism, cross-process replay.
- README Stage 5 status, hashes, coverage, and `S5-00N` bug log entries.

5C gate:

```sh
gofmt -l internal/sim internal/raft internal/storage internal/kv internal/shard internal/txn internal/scenarios cmd/simctl
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
go test ./internal/shard -count=5
go test ./internal/txn -count=5
go test ./internal/scenarios -run TestShardBankSameSeedProducesIdenticalTrace -count=5
go test ./internal/scenarios -run TestShardBankGoldenTraceSeed42
go test ./internal/scenarios -run TestShardBankSameSeedAcrossProcesses
go test ./internal/scenarios -run TestShardBankMultiSeed -count=1
make stress-shard-bank SEEDS=10000
go run ./cmd/simctl -seed 42 -scenario shard-bank -shards 3 -ticks 700 -trace
```

Every command must pass before the completed Stage 5 is presented for final
approval.

---

## 14. Verification matrix

| Area | Test | What it proves |
|------|------|----------------|
| Router determinism | `TestRouter*` | Exact topology/config map, stable key mapping |
| Genesis | `TestGenesisPartition` | Every account is owned by one shard |
| Direct ops | `TestDirect*` | Put/Get/Delete/Transfer request shapes |
| Direct atomicity | direct transfer CAS tests | No underflow, one atomic batch |
| 2PC commit | `TestCoordinatorCommit` | Prepare/decide/resolve happy path |
| 2PC abort | `TestCoordinatorAbort*` | Escrow restored, no ledger |
| Crash windows | `TestCoordinatorRecovery*` | Durable decision and resume |
| Partition | `TestCoordinatorPartition` | No partial commit; heal completes |
| Idempotence | lost-response/duplicate tests | No double apply |
| Atomicity invariant | `TestShardBankAtomicityInvariant` | Split decisions rejected |
| Conservation | `shard.conservation` + negatives | 100,000 preserved every step |
| Final state | `TestShardBankFinalState` | No prepared intents, exact final sum |
| Determinism | same-seed/interleaved/cross-process | Byte-identical trace/state |
| Golden | `TestShardBankGoldenTraceSeed42` | Reviewable canonical execution |
| Topology | `TestShardBankTopologyCoverage` | 2, 3, 4 shards all work |
| Stress | `make stress-shard-bank` | 10,000 seeds, zero violations |
| Layering | static tests | `sim`/`kv` never import shard/txn |
| Compatibility | Stage 1–4 goldens | No regression |

---

## 15. Risks and open questions

1. **Stress wall time.** 15 server nodes and multi-phase transactions will be
   slower than Stage 4 bank. The plan budgets 240 minutes for 10,000 seeds with
   8 parallel processes. If measured time is materially worse, a plan amendment
   must approve a smaller seed count or more parallelism before 5C.
2. **Cross-shard conservation cut.** The ready-leader rule (§9.6) is the
   soundness argument. If implementation finds a cut where a ready leader shows
   a to-side commit without the from-side decision, that is a protocol/safety
   bug, not a reason to weaken the invariant.
3. **Prepared-intent liveness.** A client that stops permanently leaves escrow.
   The scenario guarantees retries; the final check fails on a leak. This is
   intentional 2PC blocking, not a hidden abort.
4. **2PC abort coverage.** The forced impossible-CAS knob (§8.3) guarantees
   abort decisions. It is counted and documented; it never moves money.
5. **Golden trace size.** 19 nodes for 700 ticks produces a larger trace than
   Stage 4. If the file is unwieldy, the plan may reduce the golden run to the
   same topology but a shorter end tick, as long as the 5C final check still
   runs at 700 in tests.
6. **No coordinator group.** If reviewers prefer a dedicated replicated
   coordinator group, that is a plan amendment with a fifth group and a new
   decision log. The current design keeps the decision on the primary shard and
   is already crash-safe.
7. **Default simulator step limit.** `sim.Config.MaxSteps` defaults to
   1,000,000. The 19-node, multi-phase `shard-bank` scenario may exceed it even
   though it is well within the tick limit. If 5B measurements show that,
   `shard-bank` sets a higher deterministic `MaxSteps`; the limit is not traced
   and does not affect the golden trace. The measured value is recorded with
   the 5C evidence.

None of these risks change the safety requirements; they are implementation and
evidence-sizing questions.

---

## 16. Out of scope

- Raft snapshots, log compaction, membership changes, ReadIndex leases.
- Cross-shard Raft or a shared transaction log.
- Dynamic shard rebalancing or resharding.
- Distributed deadlock detection or lock managers (this protocol uses escrow,
  not locks).
- SQL, a React/WebSocket dashboard, or real networking.
- Byzantine faults, disk corruption beyond the existing storage checks, or
  clock skew (there is no wall clock).
- Changing Stage 4 traces, hashes, or semantics.

---

## 17. Approval checklist (approved 2026-12-13)

- [x] D1: 3 shards by default, 2–4 supported, cycling in stress.
- [x] D2: FNV-1a routing plus shard-qualified `txn/`, `ledger/`, `note/` keys.
- [x] D3: from shard is the primary and owns the decision.
- [x] D4: stateless client-driven coordinator; no coordinator Raft group.
- [x] D5: escrow/in-transit conservation formula.
- [x] D6: same-shard transfers use direct CAS.
- [x] D7: separate transfer IDs and KV command sequences.
- [x] D8: protocol records are ordinary user keys; no KV changes.
- [x] D9: no Raft/storage/KV changes; stop and amend if one is needed.
- [x] D10: ready-leader global checks, skipped until every shard has one.
- [x] Scenario timings, workload mix, chaos bounds, and final-check window.
- [x] 5A/5B/5C gates and the 10,000-seed stress budget.
- [x] No implementation code until this plan was approved.

**Approved 2026-12-13. 5A complete; 5B and 5C await their gates.**
