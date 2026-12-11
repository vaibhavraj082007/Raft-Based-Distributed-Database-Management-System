# Design & Interview Notes — `raftkv`

A concise technical reference covering the core distributed-systems and storage-engine trade-offs implemented in `raftkv`, along with real bugs surfaced by deterministic simulation testing.

---

## 1. Deterministic Simulation Architecture (`internal/sim`)

- **Single-threaded discrete-event loop:** All actors (`raft`, `storage`, `kv`, clients) implement `sim.Node` (`Start`, `HandleMessage`, `HandleTimer`, `HandleIO`) and communicate only via `sim.Env`. Events execute from a min-heap ordered deterministically by `(Tick, seq)`, eliminating OS scheduler jitter.
- **Frozen `SplitMix64` PRNG (`sim.Version = 1`):** Implemented in-repo ([`internal/sim/rand.go`](../internal/sim/rand.go)) rather than `math/rand` so seeds replay identically across Go versions and machines.
- **Crash-faithful async disk (`visible` vs `durable`):** `Append` and `Replace` modify only `visible` bytes; `Sync` / `SyncFile` promote `visible` to `durable`. `Crash(id)` drops the volatile `Node`, increments its `epoch` (causing all in-flight timers, network deliveries, and disk callbacks from the old epoch to be discarded), and reverts `visible = durable`.
- **Static AST enforcement:** [`internal/sim/static_test.go`](../internal/sim/static_test.go) parses the AST of every simulated package to ban `go`, `select`, `chan`, `time.Now`, `net`, `os.Getenv`, and `math/rand` / `crypto/rand`, and enforces one-way import layering.
- **Trade-off:** Single-threaded actors cannot exercise multi-core lock contention or arbitrary OS preemption inside a callback. In exchange, **100% of failures are deterministically reproducible** from a single integer seed (`cmd/simctl -seed <N>`) and invariants check global cluster + disk state after every single step.

---

## 2. Quorum Overlap & Persist-Before-Reply (`internal/raft`)

- **Quorum intersection:** With $N = 5$ nodes, every majority is $3$ nodes. Any two quorums share at least one node ($3 + 3 - 5 = 1$), guaranteeing that a newly elected leader's up-to-date log check (`LastLogTerm > localTerm || (LastLogTerm == localTerm && LastLogIndex >= localIndex)`) sees every committed entry.
- **Persist-before-reply rule:**
  - Elections: `startElection` persists `raft.meta` (`currentTerm`, `votedFor`) via `Replace` + `SyncFile` **before** sending `RequestVote`; `handleVoteRequest` persists term/vote updates before replying with `VoteResponse`. Without this, a node could grant a vote, crash, forget its vote, and vote for a second candidate in the same term, breaking Election Safety.
  - Replication: Followers persist new/truncated `raft.log` batches (`Append` + `SyncFile`) before replying `Success: true`. Leaders only advance `matchIndex` after durable acks and count their own `durableLastIndex` (not volatile `lastLogIndex`) in `advanceCommit`.
- **Serialized single-in-flight persistence:** `raft.Node` buffers inbound messages/timers in `inbox` while `recovering` or `busy` with a 2-phase write+sync batch.
  - **Trade-off:** Simpler crash state machine and exact persist-before-reply guarantees, at the cost of blocking message processing across the 2-tick disk write+sync latency (mitigated by setting election timeouts `12–24` ticks, $\ge 4\times$ the `3`-tick heartbeat).
- **Shared-disk `SyncFile` isolation (Stage 4):** When Raft and storage share one simulated disk inside a `kv.Node`, calling global `Sync` from one subsystem would prematurely persist unsynced writes from the other. Adding `SyncFile(tag, name)` and prefixing files (`raft/` vs `store/`) prevents cross-subsystem durability leaks.

---

## 3. Raft Figure 8 Commit Rule & Leader No-Op

- **The Figure 8 hazard:** A leader cannot safely mark a log entry from a **previous term** as committed merely by counting that a majority of nodes hold it, because a future leader from an intermediate term could overwrite it before a current-term entry anchors the prefix.
- **Implementation ([`internal/raft/replication.go`](../internal/raft/replication.go)):**
  1. `advanceCommit()` computes the majority `candidate` index from `{durableLastIndex} ∪ matchIndex`, and **explicitly refuses** to advance `commitIndex` unless `n.log[candidate].Term == n.currentTerm`.
  2. In `becomeLeader()` ([`internal/raft/election.go`](../internal/raft/election.go)), a newly elected leader immediately appends and persists an `EntryNoop` in its own `currentTerm` before sending `AppendEntries`. Once that no-op replicates to a majority, committing it indirectly commits all preceding prior-term entries.
- **Append-only truncation log (`raft.log`):** Instead of rewriting `raft.log` in place when conflicting suffixes are truncated, `raft.log` appends a `baseIndex`-tagged `R2LG` batch; boot recovery replays batches sequentially, truncating `log[:baseIndex]` deterministically when `baseIndex < len(log)`.

---

## 4. LSM-Tree Tombstones, Compaction & Crash Safety (`internal/storage`)

- **Tombstone vs. empty value distinction:** `OpDelete` stores `Value == nil` in the sorted memtable and SSTables; `OpPut` with zero-length value stores non-nil `[]byte{}`. Layered lookup (`active memtable` → `immutable memtable` → `SSTables` newest-to-oldest) stops immediately upon hitting a tombstone so older SSTables cannot resurrect deleted keys.
- **Manifest as the atomic commit point:**
  - Flush pipeline: freeze `state` → `immutable`, write + `SyncFile` `sst-NNNNNN.sst` (`S3ST`), then write + `SyncFile` `MANIFEST` (`S3MF`) updating live table list, `lastFlushedSeq`, and `AppliedIndex`. Only after `MANIFEST` syncs does the SSTable become live in memory.
  - Compaction pipeline: full compaction merges all live SSTables sorted by `(key asc, seq desc, tableID desc)`. Because **every older table participates**, tombstones can be dropped safely without resurrecting shadowed keys.
  - **Trade-off:** Full compaction and in-memory SSTable read caches simplify recovery and lookup determinism at the expense of write amplification during large backlogs (which directly surfaced in `S4-002`–`S4-005` under tight thresholds). Partial leveled compaction would require retaining tombstones whenever older overlapping tables remain outside the compaction set.
- **Crash recovery & tail truncation:** Recovery validates `MANIFEST`, validates every referenced SSTable's header CRC, block CRCs, index CRC, and `contentHash64`, ignores unreferenced orphan SSTables left by interrupted flushes/compactions, and scans WAL segments (`S3WL`). A torn or corrupt suffix in the **final** WAL segment is durably truncated via `Replace` + `SyncFile`; corruption in an older segment or sequence regression is a hard panic.

---

## 5. Atomic Deduplication & `AppliedIndex` Batching (`internal/kv`)

- **Why Raft apply isn't enough:** Raft guarantees in-order `Apply` per incarnation, **not** across crashes (`commitIndex` is volatile; on restart Raft replays from index 1), and client retries under dropped replies or leader failover can commit duplicate commands at different Raft indices.
- **Single-batch atomic state transition ([`internal/kv/node.go`](../internal/kv/node.go), [`internal/kv/pipeline.go`](../internal/kv/pipeline.go)):**
  - `drainApply()` skips any entry with `entry.Index <= durableIndex` (recovered from storage at boot).
  - For a new entry, `applyEntry` checks `n.dedup[(ClientID, Seq)]`:
    - **First application:** Evaluates CAS `Conditions` atomically against pre-batch `userKV`, applies `Ops`, caches `DedupRecord{Status, Found, Fingerprint, Value}`, and submits **one** storage batch (`AppliedIndex = entry.Index`) containing `[userOps..., Put(\x00kv/dedup/<client><seq>), Put(\x00kv/applied, index)]`.
    - **Duplicate retry:** Verifies FNV-1a command `Fingerprint` matches (panicking on client sequence reuse), skips user mutation, returns cached `Response`, and writes only `[Put(\x00kv/applied, index)]`.
- **Rule #7 response gating:** `raft.Config.SuppressClientResponses = true` prevents Raft from replying on commit. Instead, `kv.Node` stores `pendingResponses[entry.Index]` and sends `kv.response` **only inside `drainDurable()`** after storage invokes `OnDurable` post-`SyncFile`.

---

## 6. Linearizable Reads & Porcupine Verification

- **Log-serialized reads (Stage 4 trade-off):** `RequestGet` is submitted through Raft as an ordinary `EntryCommand` and waits for its storage batch (`AppliedIndex`) to sync before replying.
  - **Pros:** Trivial correctness—its linearization point is its exact Raft apply index, immune to stale leaders, asymmetric partitions, or clock drift, and works seamlessly with `(ClientID, Seq)` deduplication if a read reply is dropped.
  - **Cons:** Higher read latency (1 Raft consensus round-trip + WAL sync) and log growth vs. `ReadIndex` or leader leases (intentionally deferred until a later stage).
- **Porcupine testing (`_test.go` only):** [`internal/scenarios/kv_porcupine_test.go`](../internal/scenarios/kv_porcupine_test.go) maps each completed logical operation `[Call, Return]` (spanning internal retries) to Porcupine's sequential KV state machine with a 30s timeout (`Unknown` fails). Crucially, negative tests (`TestPorcupineCatchesStaleRead`, `TestPorcupineCatchesLostWrite`) verify that injecting a stale read or dropping an observed write turns `porcupine.Ok` into `porcupine.Illegal`.

---

## 7. Real Bugs Caught by the Simulator

Running 40,100 randomized chaos seeds caught three distinct classes of bugs:

1. **Engine / Persistence Bug (`S3-001`):**
   - *Bug:* Full compaction where every key had been tombstoned produced 0 output entries, cleared the in-memory `n.tables` slice, but forgot to clear `m.Tables` copied from the old manifest—persisting the deleted SSTables on disk so a restart resurrected tombstones.
   - *Lesson:* In-memory and persisted state transitions must share one canonical empty-set representation, verified across crash+restart cycles (`TestCompactionOfOnlyTombstonesLeavesNoTables`).
2. **Distributed Invariant / Model Bugs (`S1-001`, `S2-001`, `S4-001`):**
   - *`S2-001` (Raft seed 42):* `CommitDurability` initially flagged a partitioned old-term leader for missing entries committed by a newer majority. Leader Completeness only guarantees entries committed **at or before the leader's own term** (`TestRaftCommitDurabilityAllowsStaleLeader`).
   - *`S1-001` & `S4-001`:* Recovery/apply-order invariants initially assumed single-incarnation counts or contiguous user-command indices (forgetting cumulative journals across restarts and Raft `EntryNoop` index gaps).
3. **Workload, Threshold & Drain-Window Bugs (`S3-002`, `S4-002`–`S4-005`):**
   - *`S4-003` (KV seeds 350, 920), `S4-004` (Bank seed 20), `S4-005` (Bank seed 5704):* Tiny flush/compaction thresholds caused catch-up replay after a forced crash to alternate WAL appends with synchronous flushes/compactions, missing the 50-tick final convergence window (node 1 in seed 5704 reached 77 of 78 applied entries at tick 549). Tuning thresholds and extending the quiet drain window (`BankFinalCheck` `550→600`) resolved catch-up without relaxing convergence assertions.
