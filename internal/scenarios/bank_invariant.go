package scenarios

import (
	"fmt"
	"sort"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// BankNodeSource resolves a live KV node for a bank invariant. It must be
// deterministic and must not mutate simulation state.
type BankNodeSource func(*sim.Sim, sim.NodeID) (*kv.Node, bool)

func bankNodeSource(s *sim.Sim, id sim.NodeID) (*kv.Node, bool) {
	node, up := s.Node(id)
	if !up {
		return nil, false
	}
	n, ok := node.(*kv.Node)
	return n, ok
}

// NewBankConservationInvariant checks the exact 100,000 total on both the
// logical state and the durable storage state. Results are cached by applied
// index so an unchanged node is not rescanned on every simulator event.
func NewBankConservationInvariant(source BankNodeSource) sim.Invariant {
	if source == nil {
		source = bankNodeSource
	}
	return &bankConservationInvariant{
		source: source,
		nodes:  make(map[sim.NodeID]*bankConservationState),
	}
}

type bankConservationState struct {
	incarnation    uint64
	initialized    bool
	logical        uint64
	durable        uint64
	durableChecked bool
}

type bankConservationInvariant struct {
	source BankNodeSource
	nodes  map[sim.NodeID]*bankConservationState
}

func (b *bankConservationInvariant) Name() string { return "bank.conservation" }

func (b *bankConservationInvariant) Check(s *sim.Sim) error {
	for _, id := range s.NodeIDs() {
		n, ok := b.source(s, id)
		if !ok {
			continue
		}
		v := n.View()
		if !v.StorageReady || !v.GenesisDone {
			continue
		}
		st := b.nodes[id]
		if st == nil || st.incarnation != v.Incarnation {
			st = &bankConservationState{incarnation: v.Incarnation}
			b.nodes[id] = st
		}
		if !st.initialized || v.RaftApplied != st.logical {
			if err := checkBankConservationState(v.UserKV); err != nil {
				return fmt.Errorf("node %d logical: %w", id, err)
			}
			st.logical = v.RaftApplied
			st.initialized = true
		}
		if !st.durableChecked || v.StorageApplied != st.durable {
			sv := n.StorageView()
			if sv.Recovering {
				continue
			}
			if err := checkBankConservationState(bankUserState(sv)); err != nil {
				return fmt.Errorf("node %d durable at index %d: %w", id, sv.AppliedIndex, err)
			}
			st.durable = sv.AppliedIndex
			st.durableChecked = true
		}
	}
	return nil
}

// NewBankLedgerInvariant checks ledger record validity, the per-incarnation
// apply-order running model, and the net ledger replay.
func NewBankLedgerInvariant(source BankNodeSource, recorder *TransferRecorder) sim.Invariant {
	if source == nil {
		source = bankNodeSource
	}
	if recorder == nil {
		panic("scenarios: nil transfer recorder")
	}
	return &bankLedgerInvariant{
		source:   source,
		recorder: recorder,
		nodes:    make(map[sim.NodeID]*bankLedgerState),
	}
}

type bankLedgerState struct {
	incarnation uint64
	initialized bool

	model     map[string][]byte
	lastIndex uint64

	lastLogicalLedger int
	lastDurableLedger int
	lastDurableIndex  uint64
	durableChecked    bool
}

type bankLedgerInvariant struct {
	source   BankNodeSource
	recorder *TransferRecorder
	nodes    map[sim.NodeID]*bankLedgerState
}

func (b *bankLedgerInvariant) Name() string { return "bank.ledger" }

func (b *bankLedgerInvariant) Check(s *sim.Sim) error {
	for _, id := range s.NodeIDs() {
		n, ok := b.source(s, id)
		if !ok {
			continue
		}
		v := n.View()
		if !v.StorageReady || !v.GenesisDone {
			continue
		}
		st := b.nodes[id]
		if st == nil || st.incarnation != v.Incarnation {
			st = &bankLedgerState{incarnation: v.Incarnation}
			b.nodes[id] = st
		}
		if !st.initialized {
			sv := n.StorageView()
			if sv.Recovering {
				continue
			}
			st.model = bankUserState(sv)
			st.lastIndex = sv.AppliedIndex
			st.lastDurableIndex = sv.AppliedIndex
			st.initialized = true
		}

		changed := false
		for _, rec := range v.AppliedLog {
			if rec.Index <= st.lastIndex {
				continue
			}
			// No-op entries are not recorded in appliedLog, so Raft command
			// indices can have gaps. They mutate nothing, so skipping them is
			// correct.
			if !rec.Duplicate && rec.Request.Kind == kv.RequestBatch && rec.Response.Status == kv.StatusOK {
				for _, op := range rec.Request.Ops {
					switch op.Kind {
					case kv.OpPut:
						st.model[string(op.Key)] = append([]byte(nil), op.Value...)
					case kv.OpDelete:
						delete(st.model, string(op.Key))
					}
				}
			}
			st.lastIndex = rec.Index
			changed = true
		}
		if changed {
			if err := checkBankAccountBounds(st.model); err != nil {
				return fmt.Errorf("node %d apply-order model at index %d: %w", id, st.lastIndex, err)
			}
			if err := compareBankState(st.model, v.UserKV); err != nil {
				return fmt.Errorf("node %d apply-order model at index %d: %w", id, st.lastIndex, err)
			}
		}

		count := countLedgerKeys(v.UserKV)
		if count != st.lastLogicalLedger {
			if err := checkBankLedgerState(v.UserKV); err != nil {
				return fmt.Errorf("node %d logical at applied %d: %w", id, v.RaftApplied, err)
			}
			st.lastLogicalLedger = count
		}

		if !st.durableChecked || v.StorageApplied != st.lastDurableIndex {
			sv := n.StorageView()
			if sv.Recovering {
				continue
			}
			durable := bankUserState(sv)
			durableCount := countLedgerKeys(durable)
			if !st.durableChecked || durableCount != st.lastDurableLedger {
				if err := checkBankLedgerState(durable); err != nil {
					return fmt.Errorf("node %d durable at index %d: %w", id, sv.AppliedIndex, err)
				}
				st.lastDurableLedger = durableCount
			}
			st.lastDurableIndex = sv.AppliedIndex
			st.durableChecked = true
		}
	}
	return nil
}

func checkBankAccountBounds(user map[string][]byte) error {
	for i := 0; i < BankAccountCount; i++ {
		key := bankAccountKey(i)
		value, ok := user[key]
		if !ok {
			return fmt.Errorf("account %s is missing", key)
		}
		balance, ok := decodeBalance(value)
		if !ok {
			return fmt.Errorf("account %s has a %d-byte value", key, len(value))
		}
		if balance > BankTotal {
			return fmt.Errorf("account %s balance %d exceeds total %d", key, balance, BankTotal)
		}
	}
	return nil
}

func countLedgerKeys(user map[string][]byte) int {
	count := 0
	for key := range user {
		if len(key) >= len(bankLedgerPrefix) && key[:len(bankLedgerPrefix)] == bankLedgerPrefix {
			count++
		}
	}
	return count
}

// BankConvergenceView is the final-only replica agreement input. It is
// exported so negative tests can corrupt one field.
type BankConvergenceView struct {
	ID    sim.NodeID
	Up    bool
	Ready bool

	Recovering bool
	CaughtUp   bool
	Leader     bool

	Commit  uint64
	Applied uint64
	Durable uint64

	StorageApplied  uint64
	StorageIdle     bool
	StorageBusy     bool
	StoragePhase    string
	StorageInflight bool
	StorageQueue    int

	QueuedApplies    int
	PendingResponses int

	LogicalHash uint64
	DurableHash uint64
}

// CheckBankConvergence verifies the final replica agreement contract.
func CheckBankConvergence(views []BankConvergenceView) error {
	if len(views) != BankNodeCount {
		return fmt.Errorf("bank convergence: %d views, want %d", len(views), BankNodeCount)
	}
	leaders := 0
	for i := range views {
		v := views[i]
		if !v.Up {
			return fmt.Errorf("bank convergence: node %d is down", v.ID)
		}
		if !v.Ready {
			return fmt.Errorf("bank convergence: node %d is not ready", v.ID)
		}
		if v.Recovering || !v.CaughtUp {
			return fmt.Errorf("bank convergence: node %d is recovering or not caught up", v.ID)
		}
		if !v.StorageIdle || v.QueuedApplies != 0 || v.PendingResponses != 0 {
			return fmt.Errorf("bank convergence: node %d has queued work applies=%d pending=%d idle=%t busy=%t phase=%s inflight=%t queue=%d",
				v.ID, v.QueuedApplies, v.PendingResponses, v.StorageIdle, v.StorageBusy,
				v.StoragePhase, v.StorageInflight, v.StorageQueue)
		}
		if v.StorageApplied != v.Durable {
			return fmt.Errorf("bank convergence: node %d storage applied %d, durable %d",
				v.ID, v.StorageApplied, v.Durable)
		}
		if v.Leader {
			leaders++
		}
	}
	if leaders != 1 {
		return fmt.Errorf("bank convergence: %d leaders, want 1", leaders)
	}
	first := views[0]
	for _, v := range views[1:] {
		if v.Commit != first.Commit || v.Applied != first.Applied || v.Durable != first.Durable {
			return fmt.Errorf("bank convergence: node %d watermarks %d/%d/%d, want %d/%d/%d",
				v.ID, v.Commit, v.Applied, v.Durable, first.Commit, first.Applied, first.Durable)
		}
		if v.StorageApplied != first.StorageApplied {
			return fmt.Errorf("bank convergence: node %d storage applied %d, want %d",
				v.ID, v.StorageApplied, first.StorageApplied)
		}
		if v.LogicalHash != first.LogicalHash {
			return fmt.Errorf("bank convergence: node %d logical hash %016x, want %016x",
				v.ID, v.LogicalHash, first.LogicalHash)
		}
		if v.DurableHash != first.DurableHash {
			return fmt.Errorf("bank convergence: node %d durable hash %016x, want %016x",
				v.ID, v.DurableHash, first.DurableHash)
		}
	}
	return nil
}

// bankConvergenceViews gathers the five heavy convergence views.
func bankConvergenceViews(s *sim.Sim) ([]BankConvergenceView, error) {
	views := make([]BankConvergenceView, 0, BankNodeCount)
	for _, id := range bankServerIDs() {
		node, up := s.Node(id)
		if !up {
			views = append(views, BankConvergenceView{ID: id})
			continue
		}
		n, ok := node.(*kv.Node)
		if !ok {
			return nil, fmt.Errorf("node %d is not a KV node", id)
		}
		v := n.View()
		sv := n.StorageView()
		views = append(views, BankConvergenceView{
			ID:               id,
			Up:               true,
			Ready:            v.StorageReady && v.GenesisDone && v.RaftReady,
			Recovering:       sv.Recovering || v.Raft.Recovering,
			CaughtUp:         v.CaughtUp,
			Leader:           v.Raft.Role.String() == "leader",
			Commit:           v.RaftCommit,
			Applied:          v.RaftApplied,
			Durable:          v.DurableIndex,
			StorageApplied:   sv.AppliedIndex,
			StorageIdle:      !sv.Busy && sv.Phase == storage.PhaseIdle && !sv.Inflight && sv.QueueDepth == 0,
			StorageBusy:      sv.Busy,
			StoragePhase:     sv.Phase.String(),
			StorageInflight:  sv.Inflight,
			StorageQueue:     sv.QueueDepth,
			QueuedApplies:    v.QueuedApplies,
			PendingResponses: v.PendingResponses,
			LogicalHash:      v.LogicalHash,
			DurableHash:      bankUserHash(bankUserState(sv)),
		})
	}
	return views, nil
}

// NewBankConvergenceInvariant arms the final convergence check at a fixed tick.
func NewBankConvergenceInvariant(from sim.Tick) sim.Invariant {
	return &bankConvergenceInvariant{from: from, hashes: make(map[sim.NodeID]bankDurableHash)}
}

type bankDurableHash struct {
	valid       bool
	incarnation uint64
	applied     uint64
	hash        uint64
}

type bankConvergenceInvariant struct {
	from   sim.Tick
	hashes map[sim.NodeID]bankDurableHash
}

func (b *bankConvergenceInvariant) Name() string { return "bank.convergence" }

func (b *bankConvergenceInvariant) Check(s *sim.Sim) error {
	if s.Now() < b.from {
		return nil
	}
	views := make([]BankConvergenceView, 0, BankNodeCount)
	for _, id := range bankServerIDs() {
		node, up := s.Node(id)
		if !up {
			views = append(views, BankConvergenceView{ID: id})
			continue
		}
		n, ok := node.(*kv.Node)
		if !ok {
			return fmt.Errorf("node %d is not a KV node", id)
		}
		v := n.View()
		cache := b.hashes[id]
		if !cache.valid || cache.incarnation != v.Incarnation || cache.applied != v.StorageApplied {
			sv := n.StorageView()
			if sv.Recovering {
				return fmt.Errorf("node %d storage is recovering at final convergence", id)
			}
			cache = bankDurableHash{
				valid:       true,
				incarnation: v.Incarnation,
				applied:     sv.AppliedIndex,
				hash:        bankUserHash(bankUserState(sv)),
			}
			b.hashes[id] = cache
		}
		views = append(views, BankConvergenceView{
			ID:               id,
			Up:               true,
			Ready:            v.StorageReady && v.GenesisDone && v.RaftReady,
			Recovering:       v.Raft.Recovering,
			CaughtUp:         v.CaughtUp,
			Leader:           v.Raft.Role.String() == "leader",
			Commit:           v.RaftCommit,
			Applied:          v.RaftApplied,
			Durable:          v.DurableIndex,
			StorageApplied:   v.StorageApplied,
			StorageIdle:      !v.StorageBusy && v.StoragePhase == storage.PhaseIdle && !v.StorageInflight && v.StorageQueue == 0,
			StorageBusy:      v.StorageBusy,
			StoragePhase:     v.StoragePhase.String(),
			StorageInflight:  v.StorageInflight,
			StorageQueue:     v.StorageQueue,
			QueuedApplies:    v.QueuedApplies,
			PendingResponses: v.PendingResponses,
			LogicalHash:      v.LogicalHash,
			DurableHash:      cache.hash,
		})
	}
	return CheckBankConvergence(views)
}

// checkBankLedgerMatchesRecorder requires that the client-observed successful
// transfers and the node's ledger entries are the same set.
func checkBankLedgerMatchesRecorder(user map[string][]byte, recorder *TransferRecorder) error {
	if recorder == nil {
		return fmt.Errorf("nil transfer recorder")
	}
	entries := recorder.Entries()
	if len(entries) == 0 {
		return fmt.Errorf("no successful transfers recorded")
	}
	ledger := make(map[string]transferRecord)
	for key, value := range user {
		if len(key) < len(bankLedgerPrefix) || key[:len(bankLedgerPrefix)] != bankLedgerPrefix {
			continue
		}
		rec, err := decodeTransferRecord(value)
		if err != nil {
			return fmt.Errorf("ledger %s: %w", key, err)
		}
		ledger[key] = rec
	}
	if len(ledger) != len(entries) {
		return fmt.Errorf("ledger has %d entries, clients recorded %d successful transfers",
			len(ledger), len(entries))
	}
	seen := make(map[string]bool, len(entries))
	keys := make([]string, 0, len(ledger))
	for key := range ledger {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, t := range entries {
		if seen[t.LedgerKey] {
			return fmt.Errorf("client %d seq %d recorded ledger key %s twice",
				t.ClientID, t.Seq, t.LedgerKey)
		}
		seen[t.LedgerKey] = true
		rec, ok := ledger[t.LedgerKey]
		if !ok {
			return fmt.Errorf("recorded transfer %s is missing from the ledger", t.LedgerKey)
		}
		if rec.From != t.From || rec.To != t.To || rec.Amount != t.Amount ||
			rec.Client != t.ClientID || rec.Seq != t.Seq {
			return fmt.Errorf("recorded transfer %s does not match its ledger entry", t.LedgerKey)
		}
	}
	return nil
}
