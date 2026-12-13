# raftkv — Deterministic Replicated KV Database

`raftkv` is a 5-node replicated key-value database written from scratch in Go (`go 1.24`, zero runtime third-party dependencies; `github.com/anishathalye/porcupine` is test-only) that combines a **Raft consensus engine** (`internal/raft`), a **crash-safe WAL + LSM-tree storage engine** (`internal/storage`), and a **linearizable KV store** (`internal/kv`) supporting atomic multi-key conditional `Batch` transactions (CAS) and durable client-request deduplication—validated by a 100-account, ₹100,000 (`100,000`-unit) conservation-checked bank workload. Following the deterministic simulation testing (DST) methodology of FoundationDB and TigerBeetle, every component runs inside a single-threaded discrete-event simulator (`internal/sim`) that owns the logical clock, packet-dropping/partitioning network, crash-consistent asynchronous disks, and a single frozen `SplitMix64` PRNG, guaranteeing that **the same seed produces a byte-identical execution trace and state hash** and enabling 40,100 simulated chaos runs with zero invariant violations.

---

## Architecture

Dependency direction is strictly one-way and statically enforced by AST tests in [`internal/sim/static_test.go`](internal/sim/static_test.go) (`TestImportLayering`, `TestNoForbiddenAPIs`, `TestPorcupineTestOnly`), which also ban `go`, `select`, channels, wall-clock `time.*`, `net`, `os`/`syscall`, and external RNGs across all simulated packages:

```text
+-----------------------------------------------------------------------------------+
|  CLI & Workloads:  cmd/simctl  --->  internal/scenarios                           |
|  Scenarios: ping | raft (Troublemaker) | storage | kv | bank (100 accts / 100k)   |
|  Oracles & Checkers (test-only): Porcupine linearizability, bank conservation     |
+-----------------------------------------+-----------------------------------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|  Replicated KV Actor:  internal/kv                                                |
|  - Storage-first boot & deterministic chunked genesis (\x00kv/format, genesis)    |
|  - Queue-and-drain pipeline: Apply -> atomic Batch (user + dedup + applied) ->    |
|    storage WAL SyncFile -> OnDurable -> client kv.response                        |
|  - Namespaced subEnv: raft/ vs store/ files + domain-tagged timers/disk I/O       |
+-----------------------+-----------------------------------+-----------------------+
                        |                                   |
                        v                                   v
+-----------------------------------+   +-------------------------------------------+
|  Consensus:  internal/raft        |   |  Storage Engine:  internal/storage        |
|  - Leader election & heartbeats   |   |  - CRC32-framed WAL segments (S3WL)       |
|  - raft.meta (R2MT) & raft.log    |   |  - Sorted Memtable + Immutable Memtable   |
|  - Conflict backtracking          |   |  - Block-CRC SSTables (S3ST) + FNV hash   |
|  - Figure 8 current-term commit   |   |  - MANIFEST (S3MF) commit point           |
|  - PendingClient / AckClient      |   |  - Full compaction + tail-trunc recovery  |
+-----------------------+-----------+---+-------------------+-----------------------+
                        |                                   |
                        +-----------------+-----------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|  Deterministic Simulator:  internal/sim  (sim.Version = 1)                        |
|  - Min-heap event loop ordered by (Tick, seq) + single frozen SplitMix64 PRNG     |
|  - Fake Network: configurable latency, drops, directed blocks, partitions         |
|  - Async Crash Disk: Append/Replace -> visible; Sync/SyncFile -> durable;         |
|    Crash drops volatile Node, bumps epoch, and reverts visible = durable          |
|  - Canonical Trace + FNV-64a TraceHash() & StateHash() + post-step Invariants     |
+-----------------------------------------------------------------------------------+
```

For architectural rationale and design trade-offs, see [docs/INTERVIEW_NOTES.md](docs/INTERVIEW_NOTES.md) and the stage specifications ([PLAN.md](PLAN.md), [PLAN_STAGE2.md](PLAN_STAGE2.md), [PLAN_STAGE3.md](PLAN_STAGE3.md), [PLAN_STAGE4.md](PLAN_STAGE4.md), [PLAN_STAGE5.md](PLAN_STAGE5.md)).

---

## Verified Stress & Benchmark Summary

All multi-seed suites below ran with **every registered invariant checked after every single simulator event** (`0` violations across **40,100** chaos runs):

| Stage | Scenario | Verified Seeds | Stress Wall Time | Failure Injection Coverage | Invariants & Oracles Verified | Seed-42 Replay (`trace-hash` / `state-hash`) | Status |
|------:|----------|---------------:|-----------------:|----------------------------|-------------------------------|-----------------------------------------------|-------:|
| **1** | `ping` | **100** (`Test100SeedSmoke`) | 0.04s | Crashes, restarts, partitions, drops (`0–300‰`), latency jitter | `ping.recovery`, structural clock/queue invariants | `25895005889e1714` / `c38a6906689885f9` (500t) | **PASS** |
| **2** | `raft` | **10,000** (`make stress-raft`) | 68.27s | 5 nodes + client; crashes, restarts, isolations, partitions, drops (`0–200‰`), latency jitter | `raft.election-safety`, `raft.log-matching`, `raft.state-machine-safety`, `raft.commit-durability` | `d0231d34f3d5870d` / `e5b1a3046e6add4a` (400t) | **PASS** |
| **3** | `storage` | **10,000** (`make stress-storage`) | 7.17s | Phase-targeted crashes during WAL append/sync, SSTable flush, compaction, manifest, recovery | `storage.oracle` (possible-world atomicity), `storage.tombstones`, `storage.metadata`, `storage.checksums`, `storage.reads` | `7408c83218679e48` / `19a13003900a08ad` (400t) | **PASS** |
| **4** | `kv` | **10,000** (`make stress-kv`, 8 shards) | 6m13s | 5 KV replicas + 3 clients; storage-phase-biased crashes, partitions, drops (`50–250‰`), retries | Raft (4) + Storage (2) + `kv.applied`, `kv.pipeline`, `kv.dedup`, `kv.progress` + **Porcupine** linearizability tests | `6e1a39393d9167d4` / `cf4423f5d68ce7bd` (500t) | **PASS** |
| **4** | `bank` | **10,000** (`make stress-bank`, 8 shards) | 49m58s | 5 KV replicas + 4 clients; 100 accounts (`₹100,000` / `100,000` units), hot-set CAS contention, forced early crash, bounded partitions | All Raft/Storage/KV invariants + `bank.conservation`, `bank.ledger`, `bank.convergence` + **Porcupine** short test | `c56c42537569efd6` / `71547587871f5673` (650t) | **PASS** |

**Total verified chaos seeds:** **40,100** (`0` invariant violations). Full suite (`go test ./... -count=1`, `go test -race ./... -count=1`, `go vet ./...`, `gofmt -l .`, golden traces, cross-process replay, and `-count=5` determinism checks) passes cleanly.

---

## Quickstart & Replay Commands

Requires **Go 1.24+**.

```sh
# 1. Run all unit, invariant, determinism, Porcupine, and default 50-seed scenario tests
make test
make test-race
make vet

# 2. Replay seed 42 with full canonical event traces via cmd/simctl
go run ./cmd/simctl -seed 42 -scenario ping    -ticks 500 -trace
go run ./cmd/simctl -seed 42 -scenario raft    -ticks 400 -trace
go run ./cmd/simctl -seed 42 -scenario storage -ticks 400 -trace
go run ./cmd/simctl -seed 42 -scenario kv      -ticks 500 -trace
go run ./cmd/simctl -seed 42 -scenario bank    -ticks 650 -trace

# 3. Reproduce any historical simulator-caught bug seed directly
go run ./cmd/simctl -seed 1005 -scenario storage -ticks 400 -trace   # S3-002
go run ./cmd/simctl -seed 350  -scenario kv      -ticks 500 -trace   # S4-003
go run ./cmd/simctl -seed 20   -scenario bank    -ticks 650 -trace   # S4-004
go run ./cmd/simctl -seed 5704 -scenario bank    -ticks 650 -trace   # S4-005

# 4. Run full 10,000-seed stress suites (KV and Bank shard across SHARDS=8 by default)
make stress-raft    SEEDS=10000
make stress-storage SEEDS=10000
make stress-kv      SEEDS=10000
make stress-bank    SEEDS=10000
```

---

## Bug Log (`S1-001` – `S4-005`)

Every bug discovered by the deterministic simulator is logged here with its reproducing seed, root cause, fix, and mandatory regression test before the fix is accepted:

| ID | Stage | Scenario | Seed | Symptom | Root cause | Fix | Regression test |
|----|------:|----------|-----:|---------|------------|-----|-----------------|
| `S1-001` | 1 | `ping` | 5 (forced restarts) | Recovery invariant falsely reported a node recovered more records than it synced after 2+ restarts | Ledger tracked only the current incarnation's synced count while the disk journal is cumulative across restarts | Track cumulative synced records across incarnations keyed by incarnation counter | `TestPingInvariantAcrossMultipleRestarts` |
| `S2-001` | 2 | `raft` | 42 | `raft.commit-durability` falsely rejected a partitioned stale term-1 leader (`last log index 1 below committed index 2` at tick 147) | Invariant required every leader to contain all observed commits, whereas Leader Completeness only requires commits at or before the leader's own term | Record first observed commit term per index and qualify leader check to `<= leader.Term`; keep unqualified check on restart | `TestRaftCommitDurabilityAllowsStaleLeader` |
| `S3-001` | 3 | `storage` unit | 1 | Full compaction of all-tombstone keys cleared in-memory tables but persisted the old live-table list in `MANIFEST`; restart reloaded deleted tables | `startCompaction` copied the committed manifest and only replaced `Tables` when merged output was non-empty | Clear `m.Tables` unconditionally before conditionally installing a merged SSTable | `TestCompactionOfOnlyTombstonesLeavesNoTables` |
| `S3-002` | 3 | `storage` | 1005 (10k stress) | Tick-390 final check failed with `no compaction occurred` after final recovery loaded 2 tables | Uniform random write keys with `FlushEntries=3` overwrote existing keys instead of growing the memtable past flush threshold | Rotate write keys with a fresh 3-op batch post-chaos and set `FlushEntries=2`; regenerated Stage 3 golden trace | `TestStorageSeed1005FinalCompaction`, `TestStorageFinalState`, `TestStorageMultiSeed` |
| `S4-001` | 4 | `bank` | 42 | `bank.ledger` failed with `node 3 applied log gap: last 0, next 2` | Apply-order model expected contiguous indices in `appliedLog`, but Raft `EntryNoop` entries consume indices without a KV command | Skip no-op index gaps in the running model; no-ops mutate no user state and `\x00kv/applied` advances contiguously | `TestBankMultiSeed`, `TestBankGoldenTraceSeed42` |
| `S4-002` | 4 | `bank` | 3–40 (200-seed sweep) | Tick-550 convergence failed (`node N has queued work ... phase=wal-sync/compact-*`) | Late isolations/crashes + transfers until tick 450 left followers draining durable backlogs at tick 550 | Force early crash + auto-restart, bound isolations/partitions to 60 ticks, stop faults 50 ticks before chaos end, raise storage thresholds | `TestBankFinalState`, `TestBankMultiSeed`, `TestBankChaosCoverage` |
| `S4-003` | 4 | `kv` | 350, 920 (10k stress) | Tick-480 check failed (`storage is not idle`, applied 30 vs Raft 33) | Tiny thresholds (`FlushEntries=4`, `CompactionThreshold=2`) forced flush/compaction almost every batch, stalling catch-up | Raise KV thresholds to `FlushEntries=8`, `FlushBytes=1024`, `WALSegmentBytes=2048`, `CompactionThreshold=3`; regenerated KV golden trace | `TestKVSeed350FinalCheck`, `TestKVSeed920FinalCheck`, `TestKVMultiSeed` |
| `S4-004` | 4 | `bank` | 20 (50-seed coverage) | Tick-550 convergence failed (`phase=wal-append queue=3`, storage 61 vs Raft 66) | Restarted follower's 3-key transfer catch-up alternated WAL appends and flush/compaction past the 50-tick drain window | Raise bank thresholds to `FlushEntries=16`, `FlushBytes=2048`, `WALSegmentBytes=4096`, `CompactionThreshold=4`; regenerated bank golden trace | `TestBankSeed20FinalCheck`, `TestBankFinalState`, `TestBankChaosCoverage` |
| `S4-005` | 4 | `bank` | 5704 (10k stress) | Tick-550 convergence failed (`phase=wal-append inflight=true`, storage 77 of 78) | Node 1 crashed at tick 120, restarted at tick 187, and needed a few extra ticks to sync its 57-entry backlog through one-batch-per-entry WAL | Extend bank drain window (`BankFinalCheck` 550→600, `DefaultBankEnd` 600→650) with clients still stopping at 450; regenerated bank golden trace | `TestBankSeed5704FinalCheck`, `TestBankMultiSeed`, `TestBankChaosCoverage` |

---

## Repository Layout & Stage Status

| Stage | Layer | Package | Status |
|------:|-------|---------|--------|
| 1 | Deterministic simulator (clock, network, disk, RNG, trace, invariants) | `internal/sim` | Complete (approved 2026-11-25, `0c7d5fb`) |
| 2 | Raft (election and replication, Raft paper Figure 2 & Figure 8) | `internal/raft` | Complete (approved 2026-11-28, `c8bac13`) |
| 3 | Storage engine (CRC32 WAL, Memtable, SSTables, Manifest, Compaction) | `internal/storage` | Complete (approved 2026-12-08, `20bb54f`) |
| 4 | Linearizable KV API, CAS `Batch`, durable dedup, `kv` & `bank` scenarios | `internal/kv` | Complete (approved 2026-12-11, `510e4fc`) |
| 5 | Sharding, deterministic router, multi-shard 2PC transactions | `internal/shard`, `internal/txn` | In progress — plan approved 2026-12-13; 5A complete, 5B/5C pending |
| 6 | Tiny SQL layer, React + WebSocket dashboard | TBD | Not started |

```text
.
├── PLAN.md                   # Stage 1 specification (complete)
├── PLAN_STAGE2.md            # Stage 2 Raft specification (complete)
├── PLAN_STAGE3.md            # Stage 3 storage specification (complete)
├── PLAN_STAGE4.md            # Stage 4 replicated KV specification (complete)
├── PLAN_STAGE5.md            # Stage 5 sharding + 2PC specification (approved; 5A complete)
├── README.md
├── Makefile
├── go.mod
├── cmd/
│   └── simctl/               # CLI runner for any seed/scenario, trace & state hashes
├── docs/
│   ├── INTERVIEW_NOTES.md    # Design trade-offs & simulator-caught bugs deep dive
│   └── reports/              # Stage 1 HTML/PDF verification reports
├── internal/
│   ├── sim/                  # Event queue, SplitMix64, network, disk, trace, AST guards
│   ├── raft/                 # Stage 2 Raft (election, replication, log, invariants)
│   ├── storage/              # Stage 3 WAL + LSM engine, oracle, and invariants
│   ├── kv/                   # Stage 4 replicated KV, dedup, pipeline, and invariants
│   ├── shard/                # Stage 5 router, topology, genesis, direct single-shard ops
│   ├── txn/                  # Stage 5 deterministic 2PC coordinator and records (planned)
│   └── scenarios/            # ping, raft, storage, kv, bank workloads + Porcupine tests
└── testdata/
    ├── stage1/ping-seed-42.trace
    ├── stage2/raft-seed-42.trace
    ├── stage3/storage-seed-42.trace
    ├── stage4/{kv,bank}-seed-42.trace
    └── stage5/shard-bank-seed-42.trace   # planned
```

---

## Stage Implementation Details

### Stage 1 — Deterministic Simulator (`internal/sim`)
Single-threaded actor runtime (`Sim`) with frozen `SplitMix64` PRNG (`sim.Version = 1`), stable `(Tick, seq)` priority queue, network drops/delays/partitions, asynchronous disk where only `Sync`/`SyncFile` survives crashes, epoch-filtered timers/messages/I/O, fresh `NodeFactory` restarts, FNV-64a trace/state hashing, and the `ping` chaos scenario.

### Stage 2 — Raft Consensus (`internal/raft`)
- **2A (Election & Vote Durability):** Follower/Candidate/Leader state machine, randomized timeouts (`[12, 24]` ticks), empty `AppendEntries` heartbeats (`3` ticks), crash-safe `raft.meta` (`R2MT`, CRC32) persisted before sending vote replies, and `raft.election-safety`.
- **2B (Replication & Commit Safety):** Leader `EntryNoop` on election, CRC32-framed `raft.log` (`R2LG`) append/truncate batches, conflict backtracking (`ConflictIndex`/`ConflictTerm`), Figure 8 current-term commit rule, in-order `Apply`, and `SuppressClientResponses` / `PendingClient` / `AckClient`.
- **2C (Troublemaker):** 5-node `raft` chaos scenario + non-voting client, `raft.log-matching`, `raft.state-machine-safety`, `raft.commit-durability`, golden trace, and 10,000-seed stress verification.

### Stage 3 — WAL + LSM Storage Engine (`internal/storage`)
- **3A (WAL & Recovery):** CRC32-framed `S3WL` records with atomic `Put`/`Delete` batches and `AppliedIndex`, ack only after WAL `SyncFile`, restart replay, and durable truncation of torn/corrupt final-segment tails.
- **3B (LSM Tree):** Sorted active + immutable memtables, CRC32-protected `S3ST` SSTables with block indexes and FNV-64a `contentHash64`, `S3MF` `MANIFEST` as atomic commit point for live tables and `lastFlushedSeq`, explicit tombstones shadowing older versions, and full compaction.
- **3C (Storage Chaos & Oracle):** Single-node `storage` chaos scenario crashing across WAL, flush, compaction, manifest, and recovery phases; resolves uncertain writes atomically via `storage.oracle`, `storage.tombstones`, `storage.metadata`, `storage.checksums`, and `storage.reads`.

### Stage 4 — Linearizable Replicated KV & Bank (`internal/kv`)
- **4A (Integration & Dedup):** Shared-disk isolation (`raft/` and `store/` prefixes, per-file `SyncFile`, domain-tagged tags), storage-first boot, deterministic chunked genesis (`\x00kv/format`, `\x00kv/genesis`), queue-and-drain `Apply`/`OnDurable` pipeline, and atomic single-batch persistence of user ops + `\x00kv/dedup/<client><seq>` + `\x00kv/applied`.
- **4B (Linearizable Reads & Porcupine):** Log-serialized `Get` operations, timer-driven client retries reusing `(ClientID, Seq)`, history recording, and test-only Porcupine linearizability verification (with negative stale-read and lost-write tests).
- **4C (KV & Bank Chaos):** 5-replica `kv` (16 keys, 3 clients) and `bank` (100 accounts, ₹100,000 / 100,000 units, 4 clients, hot-set CAS transfers + `ledger/` records) scenarios, `kv.applied`/`kv.pipeline`/`kv.dedup` and `bank.conservation`/`bank.ledger`/`bank.convergence` invariants, golden traces, and 10,000-seed sharded stress targets for both.

### Stage 5 — Sharding & Two-Phase Commit (5A complete; 5B/5C pending)
- **5A (Router & Direct Ops, complete):** `internal/shard` with 2–4 independent five-node groups, deterministic FNV-1a key routing (plus shard-qualified `txn/`, `ledger/`, and `note/` keys), per-shard genesis, and direct `Put`/`Get`/`Delete`/same-shard `Transfer`.
- **5B (2PC):** `internal/txn` with replicated `Prepare` intents, a durable commit/abort decision on the from-account shard, escrow-based conservation, idempotent resolution, and fresh-coordinator recovery across every crash window and partition.
- **5C (Shard Bank):** `-scenario shard-bank` with 100 accounts × ₹1,000 = ₹100,000, intra- and cross-shard transfers, per-shard Raft/storage invariants plus the global KV invariants, `shard.conservation` and `txn.atomicity`, golden trace `testdata/stage5/shard-bank-seed-42.trace`, and 10,000-seed `stress-shard-bank`.
- The plan is approved; 5B and 5C remain gated. The full design, failure semantics, invariants, timings, and 5A/5B/5C gates are in [`PLAN_STAGE5.md`](PLAN_STAGE5.md).

---

## Non-Negotiable Determinism Rules

1. Go standard library only in production; `github.com/anishathalye/porcupine` is confined strictly to `_test.go` files.
2. No `time.Now`, real timers, goroutines, channels, `select`, `os`/`syscall`, or `net` inside simulated packages.
3. Exactly one seeded PRNG (`SplitMix64`) per simulation; all draws flow through `sim.Env` in event order.
4. No unsorted Go map iteration anywhere it can affect behavior, RNG draws, encodings, traces, or state hashes.
5. Committed state and replies that depend on durability are persisted and `SyncFile`-completed before any RPC or client response is sent.
6. Invariants run after **every simulation step**, not only at the end.
7. Every failure reports seed, scenario, version, step, tick, event, trace tail, and a one-command replay string.

Regenerate golden traces only after intentional behavior changes:
```sh
go test ./internal/scenarios -run TestGoldenTraceSeed42 -update
go test ./internal/scenarios -run TestRaftGoldenTraceSeed42 -update
make golden-stage3
make golden-stage4
```
