# raftkv — deterministic Raft KV lab

A 5-node replicated key-value database in Go with a from-scratch Raft
implementation, running entirely inside a deterministic simulation tester in
the style of FoundationDB and TigerBeetle.

The simulator owns the clock, network, disks, node lifecycle, and randomness.
There is exactly one seeded random number generator per simulation. If a bug
appears on seed `N`, the same seed must replay the same execution and the same
failure.

## Status

**Stage 1 — deterministic simulator — Complete (approved 2026-11-25, commit `0c7d5fb`).**

**Stage 2 — Raft — Complete (approved 2026-11-28, commit `c8bac13`).**

**Stage 3 — storage engine — Complete (approved 2026-12-08).**

**Stage 4 — linearizable replicated KV — Complete (approved 2026-12-11).**

The Stage 1 simulator, chaos scenario, CLI, golden trace, and full test suite are
approved and pushed. Stage 2's 5-node Raft implementation, Troublemaker scenario,
invariants, golden trace, and 10,000-seed stress run are approved and pushed.
Stage 1 is specified in [PLAN.md](PLAN.md); Stage 2 is specified in
[PLAN_STAGE2.md](PLAN_STAGE2.md); Stage 3 is specified in
[PLAN_STAGE3.md](PLAN_STAGE3.md); Stage 4 is specified in
[PLAN_STAGE4.md](PLAN_STAGE4.md). Sub-phases 4A, 4B, and 4C are complete and
approved.

Sub-phase 2A implements actor-based leader election, empty `AppendEntries`
heartbeats, crash-safe `currentTerm`/`votedFor` persistence, and the per-step
Election Safety invariant in `internal/raft`. Sub-phase 2B adds the leader
no-op, durable `raft.log` append/truncate batches, `AppendEntries` replication
with conflict backtracking, majority commit with the Figure 8 current-term
rule, in-order exactly-once apply, restart replay, and leader/follower client
request handling with exported client codecs. Sub-phase 2C adds the 5-node
Troublemaker scenario, a non-voting client workload, crashes/restarts,
drops/delays/partitions, the Log Matching, State Machine Safety, and Commit
Durability invariants, the `raft` CLI target, and the reviewed golden trace.
Stage 2 is complete and approved.

Sub-phase 3A adds the WAL-only storage engine in `internal/storage`: canonical
CRC32-framed batches with ordered `Put`/`Delete` ops and an applied index, a
sorted in-memory state rebuilt from the WAL, a one-in-flight append/sync
pipeline, acknowledgement only after `Sync`, restart replay, and durable
truncation of a torn or corrupt final-segment tail. 3A is complete and approved.

Sub-phase 3B extends the engine into a small LSM tree: a sorted memtable and
immutable memtable, deterministic flush thresholds, CRC32-protected immutable
SSTables with a block index and content hash, a CRC32-protected manifest as the
commit point for the live table set / `lastFlushedSeq` / applied index,
crash-safe flush and full-compaction pipelines, explicit tombstones that shadow
older versions, layered reads (active memtable, immutable memtable,
newest-to-oldest SSTables), and restart recovery that validates the manifest and
every live table, ignores orphaned tables, skips WAL records at or below
`lastFlushedSeq`, and re-flushes a post-recovery memtable before going live. The
3B gate passes:

```sh
gofmt -l internal/storage
go test ./internal/storage -count=5
go test ./...
go test -race ./...
go vet ./...
```

The 3C gate passes:

```sh
gofmt -l internal/storage internal/scenarios cmd/simctl
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
go test ./internal/storage -count=5
go test ./internal/scenarios -run TestStorageSameSeedProducesIdenticalTrace -count=5
go test ./internal/scenarios -run TestStorageGoldenTraceSeed42
go test ./internal/scenarios -run TestStorageSameSeedAcrossProcesses
go test ./internal/scenarios -run TestStorageMultiSeed -count=1
make stress-storage SEEDS=10000
go run ./cmd/simctl -seed 42 -scenario storage -ticks 400 -trace
```

Sub-phase 3C adds the `storage` chaos scenario and its `storage.oracle`,
`storage.tombstones`, `storage.metadata`, `storage.reads`, and
`storage.checksums` per-step invariants. The scenario runs one storage node
with small flush/compaction thresholds and one deterministic client/oracle
actor, crashes and restarts storage during WAL, flush, compaction, manifest,
and recovery phases, probes uncertain batches to resolve them atomically, and
finalizes to an idle, fully recovered node. The golden trace is
`testdata/stage3/storage-seed-42.trace`; the fast multi-seed suite defaults to
50 seeds and the stress target runs 10,000. Stage 3 is complete and approved.

Verified commands:

```sh
go test ./...
go test -race ./...
go vet ./...
go test ./internal/raft -count=5
go test ./internal/storage -count=5
go test ./internal/scenarios -run TestSameSeedProducesIdenticalTrace -count=5
go test ./internal/scenarios -run TestRaftSameSeedProducesIdenticalTrace -count=5
go test ./internal/scenarios -run TestStorageSameSeedProducesIdenticalTrace -count=5
go test ./internal/scenarios -run TestRaftMultiSeed -count=1
go test ./internal/scenarios -run TestStorageMultiSeed -count=1
make stress-raft SEEDS=10000
make stress-storage SEEDS=10000
go run ./cmd/simctl -seed 42 -scenario ping -ticks 500 -trace
go run ./cmd/simctl -seed 42 -scenario raft -ticks 400 -trace
go run ./cmd/simctl -seed 42 -scenario storage -ticks 400 -trace
```

The Stage 2 verification matrix and gate commands are in
[PLAN_STAGE2.md](PLAN_STAGE2.md).

## Non-negotiable rules

1. Go only; standard library except Porcupine for linearizability checks.
2. No `time.Now`, real timers, real goroutines, channels, or real networking
   inside simulated code. Time, scheduling, I/O, and randomness come from the
   simulator.
3. Exactly one seeded PRNG per simulation. All draws go through it in a
   deterministic order.
4. Every simulation run records its seed, scenario, and config so a failure can
   be replayed with one command.
5. Invariants are checked after every simulation step, not only at the end.
6. Tests are written for each stage before moving to the next stage.
7. Committed state is persisted before any RPC reply that depends on it.
8. Same seed + same binary + same config = byte-identical trace and final state.

## Target architecture

| Stage | Layer | Package | Status |
|------:|-------|---------|--------|
| 1 | Deterministic simulator (clock, network, disk, RNG, trace, invariants) | `internal/sim` | Complete (approved) |
| 2 | Raft (election and replication, Raft paper Figure 2) | `internal/raft` | Complete (approved 2026-11-28) |
| 3 | Storage engine (WAL, then LSM-tree) | `internal/storage` | Complete (approved 2026-12-08) |
| 4 | Linearizable KV API with client request ID deduplication | `internal/kv` | Complete (approved 2026-12-11) |
| 5 | Sharding, multi-shard transactions | TBD | Not started |
| 6 | Tiny SQL layer, React + WebSocket dashboard | TBD | Not started |

Later layers may import `internal/sim`; `internal/sim` must never import them.
Simulation code is single-threaded and event-driven.

## Repository layout

```text
.
├── PLAN.md                 # Stage 1 specification
├── PLAN_STAGE2.md          # Stage 2 Raft specification
├── PLAN_STAGE3.md          # Stage 3 storage specification (complete)
├── PLAN_STAGE4.md          # Stage 4 replicated KV specification (complete)
├── README.md
├── Makefile
├── go.mod
├── cmd/
│   └── simctl/             # run a scenario by seed, print trace/hashes
├── internal/
│   ├── sim/                # event queue, RNG, network, disk, trace, invariants
│   ├── raft/               # Stage 2 Raft (2A election, 2B replication, 2C invariants)
│   ├── storage/            # Stage 3 WAL + LSM engine, oracle, and invariants
│   ├── kv/                 # Stage 4 replicated KV, dedup, and invariants
│   └── scenarios/          # ping + raft + storage + kv/bank scenarios
├── testdata/
│   ├── stage1/
│   │   └── ping-seed-42.trace
│   ├── stage2/
│   │   └── raft-seed-42.trace
│   ├── stage3/
│   │   └── storage-seed-42.trace
│   └── stage4/
│       ├── kv-seed-42.trace
│       └── bank-seed-42.trace
```

Stage 1 includes a frozen SplitMix64 PRNG, stable `(tick, sequence)` event
ordering, network drops/delays/partitions, an asynchronous disk where only
`Sync` survives crashes, epoch-filtered messages/timers/I/O, crash-safe fresh
node factories, canonical traces and state hashes, per-step invariants, a
100-seed smoke test, and a static API guard against non-deterministic APIs.

## Determinism rules for contributors

- Use only `internal/sim`'s `Rand` via the simulation environment. Never import
  `math/rand`, `math/rand/v2`, or `crypto/rand` in simulated packages.
- Use logical `sim.Tick` values. No wall-clock APIs, timers, or sleeps.
- No `go` statements, channels, or `select` in simulated packages. Nodes are
  actors driven by events from the single simulator loop.
- Never iterate a Go map when order can affect behavior, RNG consumption, or
  output. Sort keys first.
- Never put a map, pointer, goroutine ID, or wall-clock timestamp into a trace.
  Format trace fields explicitly.
- All node-visible state must be reachable from the event loop. No background
  work may mutate state.
- If behavior changes in a way that changes RNG draws or event ordering, bump
  the simulation version recorded in traces and note it in the bug log. Old
  seeds replay exactly on the same version; reproducing across versions means
  checking out the recorded commit.

A static test enforces the API bans above for simulation packages.

## Running

Requires Go 1.24 or newer.

```sh
make test          # go test ./...
make test-race     # go test -race ./...
make vet           # go vet ./...
make sim           # go run ./cmd/simctl -seed 1 -scenario ping -trace
make sim-raft      # go run ./cmd/simctl -seed 1 -scenario raft -ticks 400 -trace
make sim-storage   # go run ./cmd/simctl -seed 1 -scenario storage -ticks 400 -trace
make stress-raft SEEDS=10000     # explicit 10,000-seed Raft stress target
make stress-storage SEEDS=10000  # explicit 10,000-seed storage stress target

# Replay a failing seed (the failure report prints the exact command):
go run ./cmd/simctl -seed <N> -scenario ping -ticks <T> -trace
go run ./cmd/simctl -seed <N> -scenario raft -ticks <T> -trace
go run ./cmd/simctl -seed <N> -scenario storage -ticks <T> -trace
```

Stage 3 storage commands:

```sh
make sim-storage                # storage chaos run, seed 1
make stress-storage SEEDS=10000 # explicit 10,000-seed storage stress target
go run ./cmd/simctl -seed 42 -scenario storage -ticks 400 -trace
```

Regenerate the reviewed golden traces after an intentional behavior change:

```sh
go test ./internal/scenarios -run TestGoldenTraceSeed42 -update
go test ./internal/scenarios -run TestRaftGoldenTraceSeed42 -update
make golden-stage3   # TestStorageGoldenTraceSeed42 -update
```

## Stage 2 plan (complete)

Stage 2 is split into three independently testable gates, specified in
[PLAN_STAGE2.md](PLAN_STAGE2.md):

- **2A — Election and durable vote state (approved):** roles, randomized
  timeouts, `RequestVote`, empty heartbeats, crash-safe
  `currentTerm`/`votedFor`, and the Election Safety invariant.
- **2B — Replication and commit safety (approved):** leader no-op and log
  persistence, `AppendEntries` replication, conflict backtracking, durable
  append/truncate, commit/apply, client request handling, and the Figure 8
  current-term commit rule.
- **2C — Troublemaker (approved):** the 5-node `raft` scenario, client actor and
  workload, crashes/restarts, drops/delays/partitions, the Log Matching, State
  Machine Safety, and Commit Durability invariants, golden trace, and the
  10,000-seed stress target.

Stage 2 is complete and approved. The Stage 3 plan was approved on 2026-12-01;
3A, 3B, and 3C are complete.

## Stage 3 plan (approved 2026-12-01; complete)

Stage 3 is split into three independently testable gates, specified in
[PLAN_STAGE3.md](PLAN_STAGE3.md):

- **3A — WAL and crash recovery (approved):** canonical CRC32-framed
  `Put`/`Delete` records, atomic batches with an applied-index field,
  acknowledge only after the asynchronous `Sync` completes, restart replay, and
  torn/corrupt/unsynced tail truncation.
- **3B — Memtable, SSTables, and compaction (approved):**
  deterministic sorted memtable, immutable checksummed SSTables, manifest commit
  ordering, flush thresholds, tombstones, and deterministic full compaction that
  resolves shadowed keys and drops tombstones only when every older table is
  included.
- **3C — Storage chaos scenario and oracle invariants (complete):** the
  `storage` scenario, randomized workload with crashes at every
  write/flush/compaction phase, the durability/atomicity/read/tombstone/checksum
  invariants, golden trace, and the 10,000-seed stress target.

3A, 3B, and 3C are complete and approved. Stage 3 is complete.

## Stage 4 implementation

Stage 4 wires the approved Raft and storage actors into one linearizable
replicated KV store, specified in [PLAN_STAGE4.md](PLAN_STAGE4.md). It is split
into three independently testable gates:

- **4A — Integration and dedup:** one simulator node per KV replica with
  namespaced `raft/` and `store/` files, per-file `SyncFile`, storage-first boot,
  deterministic genesis, embedded Raft with response suppression, the
  apply/durable queue pipeline, and atomic exactly-once dedup records.
- **4B — Linearizable reads and Porcupine:** log-serialized reads, timer-driven
  client retries with stable sequences, a KV history recorder, and a
  test-only Porcupine model that must accept real histories and reject
  perturbed ones.
- **4C — KV and bank chaos:** the full `kv` and `bank` scenarios, 100-account
  conservation, ledger replay, five-replica convergence, golden traces,
  negative invariant tests, and 10,000-seed stress targets for both scenarios.

The `kv` scenario runs five replicas with three clients and a 16-key workload;
the `bank` scenario runs five replicas with four clients transferring among 100
accounts holding exactly 100,000 units. Both use crashes, restarts,
partitions, drops, and latency changes, and require all replicas to converge on
the canonical logical and durable user-state hashes before the final check.

4A, 4B, and 4C are complete and approved (2026-12-11); Stage 4 is
complete. The generated traces are
`testdata/stage4/kv-seed-42.trace` and `testdata/stage4/bank-seed-42.trace`.
Use `make sim-kv`, `make sim-bank`, `make stress-kv SEEDS=10000`, and
`make stress-bank SEEDS=10000` to reproduce the runs. The stress targets split
the seed range across `SHARDS` test processes (default 8); set `SHARDS=1` for a
single sequential run.

The 4A/4B/4C gate passes:

```sh
gofmt -l internal/sim internal/raft internal/storage internal/kv internal/scenarios cmd/simctl
go test ./internal/sim ./internal/raft ./internal/storage ./internal/kv -count=5
go test ./internal/scenarios -run TestKV -count=5
go test ./internal/scenarios -run 'TestKVLinearizable|TestPorcupine' -count=5
go test ./internal/scenarios -run 'TestKV(SameSeed|DifferentSeeds|Interleaved|ReplayPrefix)' -count=5
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
go test ./internal/scenarios -run TestKVGoldenTraceSeed42
go test ./internal/scenarios -run TestBankGoldenTraceSeed42
go test ./internal/scenarios -run TestKVSameSeedAcrossProcesses
go test ./internal/scenarios -run TestBankSameSeedAcrossProcesses
go test ./internal/scenarios -run 'TestBankLinearizableShort|TestPorcupine' -count=5
go test ./internal/scenarios -run TestKVMultiSeed -count=1
go test ./internal/scenarios -run TestBankMultiSeed -count=1
make stress-kv SEEDS=10000
make stress-bank SEEDS=10000
go run ./cmd/simctl -seed 42 -scenario kv -ticks 500 -trace
go run ./cmd/simctl -seed 42 -scenario bank -ticks 650 -trace
```

## Bug log

Every bug found by the simulator must be recorded here before its fix is
accepted. The seed, scenario, and regression test are mandatory. Stage 2 bugs
are appended as `S2-00N`; Stage 3 bugs are appended as `S3-00N`; Stage 4 bugs
are appended as `S4-00N` with the same fields. The Stage 1 entry below
remains as the first record.

| ID | Stage | Scenario | Seed | Symptom | Root cause | Fix | Regression test |
|----|------:|----------|-----:|---------|------------|-----|-----------------|
| S1-001 | 1 | ping | 5 (forced restarts) | Recovery invariant would falsely report that a node recovered more records than it synced after two or more restarts | The ledger tracked only the current incarnation's synced count, while the journal is cumulative across incarnations | Track cumulative synced records across all incarnations, keyed by an incarnation counter | `TestPingInvariantAcrossMultipleRestarts` |
| S2-001 | 2 | raft | 42 | Commit Durability falsely rejected a stale term-1 leader that was partitioned from the term-2 majority (`leader node 1 ... has last log index 1 below committed index 2`, observed at tick 147 during 2C development) | The invariant required every current leader to contain every observed committed entry, but Leader Completeness only requires entries committed at or before the leader's own term; an old leader may legally be unaware of a newer majority's commits | Record the first observed commit term for each index and qualify the leader check to entries committed at or before the leader's term; keep the unqualified committed-loss check on restart | `TestRaftCommitDurabilityAllowsStaleLeader` |
| S3-001 | 3 | storage unit | 1 | A full compaction whose merged result was empty (every key tombstoned) installed an empty in-memory table set but wrote the previous live-table list into the new manifest; a restart reloaded the old tables and reported a nonzero tombstone count, diverging from the pre-crash view | `startCompaction` copied the committed manifest and replaced `Tables` only when the merged result was non-empty, so the empty-result path persisted the previous list | Clear `m.Tables` before conditionally installing the single merged table; an empty merge now persists an empty table list | `TestCompactionOfOnlyTombstonesLeavesNoTables` |
| S3-002 | 3 | storage | 1005 (10,000-seed stress) | At tick 390 the final check failed with `no compaction occurred (flushes=1 tables=2 seq=7/10)`; the final recovery loaded two tables, but the clean window produced too few new memtable entries to trigger a flush, so no compaction ever committed in that incarnation | The 3C workload chose write keys uniformly at random with `FlushEntries=3`; repeated overwrites did not grow the memtable past the flush threshold after the final restart, so the compaction pipeline was never entered | Rotate write keys and use a fresh-key 3-op batch after chaos ends, and set `FlushEntries=2`; this guarantees a final flush and compaction without changing engine semantics. Regenerated the Stage 3 golden trace | `TestStorageSeed1005FinalCompaction`, `TestStorageFinalState`, `TestStorageMultiSeed` |
| S4-001 | 4 | bank | 42 | `bank.ledger` failed during 4C development with `node 3 applied log gap: last 0, next 2` | The apply-order model required contiguous indices in `appliedLog`, but Raft no-op entries consume indices without producing a KV application record | Skip command-index gaps in the running model; no-op entries mutate no user state, and the persisted applied watermark still advances contiguously | `TestBankMultiSeed`, `TestBankGoldenTraceSeed42` |
| S4-002 | 4 | bank | 3, 4, 5, 8, 9, 11, 15, 17, 22, 29, 39, 40 (initial 200-seed sweep) | The tick-550 final check failed with `bank convergence: node N has queued work ... idle=false busy=true phase=wal-sync/compact-*` on one replica | Chaos could isolate or crash a replica late, and clients kept issuing new transfers until tick 450, so a follower was still replaying/compacting its durable backlog when convergence ran | Force one early crash with an automatic restart, bound partitions/isolation to 60 ticks, stop new faults 50 ticks before chaos end, finish in-flight transfers when clients reach their stop tick, restart every replica at tick 500, and use larger storage flush/WAL thresholds so the final backlog drains | `TestBankFinalState`, `TestBankMultiSeed`, `TestBankChaosCoverage` |
| S4-003 | 4 | kv | 350, 920 (10,000-seed stress) | At tick 480 the final check failed with `kv final check: node N storage is not idle (recovering=false busy=true phase=wal-append inflight=true queued=1)`; a replica restarted during chaos had storage applied 30 while Raft had applied 33 | The KV storage config (`FlushEntries=4`, `FlushBytes=512`, `WALSegmentBytes=512`, `CompactionThreshold=2`) forced a flush or compaction around almost every applied batch; a replica that restarted mid-run could not drain its apply backlog within the final window | Raise the KV storage thresholds to `FlushEntries=8`, `FlushBytes=1024`, `WALSegmentBytes=2048`, `CompactionThreshold=3` so a restarted replica catches up before the tick-480 check while still exercising flushes, compactions, and storage-phase crashes. Regenerated the KV golden trace | `TestKVSeed350FinalCheck`, `TestKVSeed920FinalCheck`, `TestKVMultiSeed` |
| S4-004 | 4 | bank | 20 (50-seed coverage run) | At tick 550 the convergence check failed with `bank convergence: node 2 has queued work ... phase=wal-append queue=3`; node 2's storage applied index was 61 while Raft had applied 66 | A replica restarted by the forced-crash window was still draining its storage apply backlog; with 8-entry flushes and a 3-table compaction threshold, catch-up alternated flush/compaction and WAL appends long enough to miss the 50-tick final window | Raise the bank storage thresholds to `FlushEntries=16`, `FlushBytes=2048`, `WALSegmentBytes=4096`, `CompactionThreshold=4` so the same backlog drains before the convergence check without disabling storage phases. Regenerated the bank golden trace | `TestBankSeed20FinalCheck`, `TestBankFinalState`, `TestBankChaosCoverage` |
| S4-005 | 4 | bank | 5704 (10,000-seed stress) | At tick 550 the convergence check failed with `bank convergence: node 1 has queued work applies=0 pending=0 idle=false busy=true phase=wal-append inflight=true queue=0`; node 1 had Raft applied 74 but storage applied 41 at tick 450 after its forced crash at tick 120 | The finalizer's 50-tick quiet window was too short: node 1 restarted at tick 187 with durable index 17 and legitimately replayed a 57-entry Raft backlog through the one-batch-per-entry storage pipeline; it reached storage applied 77 of 78 at tick 549 and needed a few more ticks to sync the final batch and finish a flush/compaction | Extend the bank final window: `BankFinalCheck` 550→600 and `DefaultBankEnd` 600→650, keeping clients stopped at 450. This gives a 100-tick drain window without changing storage behavior or weakening the convergence assertions. Regenerated the bank golden trace | `TestBankSeed5704FinalCheck`, `TestBankMultiSeed`, `TestBankChaosCoverage` |

## Stage gates

A stage is complete only when:

1. Its plan is approved.
2. Implementation and tests are complete.
3. `go test ./...` and `go vet ./...` pass.
4. Test output has been shown and the user has approved moving on.

For Stage 2, each of 2A, 2B, and 2C has its own gate and verification commands
in [PLAN_STAGE2.md](PLAN_STAGE2.md). The full 10,000-seed stress run was required
before Stage 2 was approved. Stage 3 follows the same rule: 3A, 3B, and 3C each
have a gate in [PLAN_STAGE3.md](PLAN_STAGE3.md). The 3C gate and 10,000-seed
storage stress run passed; Stage 3 is complete and approved. Stage 4 follows the
same pattern with 4A, 4B, and 4C gates in
[PLAN_STAGE4.md](PLAN_STAGE4.md); 4A, 4B, and 4C are complete, and Stage 4 is
complete and approved (2026-12-11).

No code for a later stage is written early.
