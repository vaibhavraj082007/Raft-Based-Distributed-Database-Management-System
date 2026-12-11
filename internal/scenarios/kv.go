package scenarios

import (
	"fmt"

	"raftkv/internal/kv"
	"raftkv/internal/raft"
	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// Stage 4 kv scenario.
const (
	KVScenario    = "kv"
	KVNodeCount   = 5
	KVClientCount = 3
	KVKeyCount    = 16

	KVChaosStart = sim.Tick(40)
	KVChaosEnd   = sim.Tick(240)
	KVClientStop = sim.Tick(380)
	KVFinalize   = sim.Tick(420)
	KVFinalCheck = sim.Tick(480)
	DefaultKVEnd = sim.Tick(500)
)

const kvKeyPrefix = "k"

// KVRun owns one KV scenario run and the records the tests inspect after it
// finishes. It is returned by NewKVScenario; the CLI only uses Sim.
type KVRun struct {
	Sim      *sim.Sim
	History  *HistoryRecorder
	Progress *KVProgress

	clients []*kvClient
}

// NewKV builds the 5-node KV scenario for the CLI.
func NewKV(cfg sim.Config, end sim.Tick) (*sim.Sim, error) {
	run, err := NewKVScenario(cfg, end)
	if err != nil {
		return nil, err
	}
	return run.Sim, nil
}

// NewKVScenario builds the 5-node KV scenario, starts it, and schedules the
// chaos driver and finalizer. Chaos runs at fixed ticks; a smaller end tick
// simply stops before the later scheduled events.
func NewKVScenario(cfg sim.Config, end sim.Tick) (*KVRun, error) {
	if end < 0 {
		return nil, fmt.Errorf("scenarios: kv end tick must be >= 0, got %d", end)
	}
	if cfg.Scenario == "" {
		cfg.Scenario = KVScenario
	}
	s, err := sim.New(cfg)
	if err != nil {
		return nil, err
	}

	ids := make([]sim.NodeID, KVNodeCount)
	for i := range ids {
		ids[i] = sim.NodeID(i + 1)
	}
	clientIDs := make([]sim.NodeID, KVClientCount)
	for i := range clientIDs {
		clientIDs[i] = sim.NodeID(KVNodeCount + 1 + i)
	}

	history := &HistoryRecorder{}
	progress := &KVProgress{}
	recorder := raft.NewApplyRecorder(ids)
	nodeCfg := kvNodeConfig(ids)
	clientKeys := make([]string, KVKeyCount)
	for i := range clientKeys {
		clientKeys[i] = fmt.Sprintf("%s%02d", kvKeyPrefix, i)
	}

	for _, id := range ids {
		nodeID := id
		cfg := nodeCfg
		cfg.ID = nodeID
		cfg.Peers = peersExcept(ids, nodeID)
		cfg.TrackApplied = true
		cfg.ObserveApply = func(entry raft.Entry) { recorder.Apply(nodeID, entry) }
		cfg.ObserveResponse = progress.observeResponse
		if err := s.AddNode(nodeID, kv.NewFactory(cfg)); err != nil {
			return nil, err
		}
	}

	run := &KVRun{Sim: s, History: history, Progress: progress}
	for i, id := range clientIDs {
		client := &kvClient{
			id:       id,
			index:    i,
			keys:     clientKeys,
			servers:  append([]sim.NodeID(nil), ids...),
			stop:     KVClientStop,
			history:  history,
			progress: progress,
		}
		run.clients = append(run.clients, client)
		if err := s.AddNode(id, func(env sim.Env) sim.Node {
			client.env = env
			return client
		}); err != nil {
			return nil, err
		}
	}

	s.RegisterInvariant(raft.NewElectionSafetyWithSource(ids, kvRaftView))
	s.RegisterInvariant(raft.NewLogMatchingWithSource(ids, kvRaftView))
	s.RegisterInvariant(raft.NewStateMachineSafetyWithSource(recorder, kvRaftView))
	s.RegisterInvariant(raft.NewCommitDurabilityWithSource(ids, recorder, kvRaftView))
	for _, id := range ids {
		nodeID := id
		s.RegisterInvariant(namedInvariant{
			inv:  storage.NewMetadataInvariantWithSource(nodeID, kvStorageView),
			name: fmt.Sprintf("storage.metadata[%d]", nodeID),
		})
		s.RegisterInvariant(namedInvariant{
			inv:  storage.NewChecksumsInvariantWithSource(nodeID, kvStorageView),
			name: fmt.Sprintf("storage.checksums[%d]", nodeID),
		})
	}
	s.RegisterInvariant(kv.NewAppliedInvariant(kvNodeSource))
	s.RegisterInvariant(kv.NewPipelineInvariant(kvNodeSource))
	s.RegisterInvariant(kv.NewDedupInvariant(kvNodeSource))
	s.RegisterInvariant(sim.NewInvariant("kv.progress", progress.Check))

	if err := s.Start(); err != nil {
		return nil, err
	}

	chaos := &kvChaosState{}
	if KVChaosEnd > KVChaosStart {
		if err := s.ScheduleFunc(KVChaosStart, "chaos", func(s *sim.Sim) error {
			return runKVChaos(s, chaos, progress, KVChaosEnd)
		}); err != nil {
			return nil, err
		}
		if err := s.ScheduleFunc(KVChaosEnd, "chaos-heal", func(s *sim.Sim) error {
			s.HealAll()
			progress.heals++
			if err := s.SetDropPermille(0); err != nil {
				return err
			}
			progress.dropChanges++
			if err := s.SetLatency(1, 3); err != nil {
				return err
			}
			progress.latencyChanges++
			for _, id := range ids {
				if !s.IsUp(id) {
					if err := s.Restart(id); err != nil {
						return err
					}
					progress.restarts++
				}
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	if err := s.ScheduleFunc(KVFinalize, "finalize", finalizeKV); err != nil {
		return nil, err
	}
	if err := s.ScheduleFunc(KVFinalCheck, "verify", func(s *sim.Sim) error {
		return verifyKV(s, run.clients, history, progress)
	}); err != nil {
		return nil, err
	}
	return run, nil
}

func kvNodeConfig(ids []sim.NodeID) kv.Config {
	return kv.Config{
		Peers:                      peersExcept(ids, ids[0]),
		HeartbeatInterval:          3,
		ElectionTimeoutMin:         12,
		ElectionTimeoutMax:         24,
		MaxAppendEntries:           64,
		StorageFlushEntries:        8,
		StorageFlushBytes:          1024,
		StorageWALSegmentBytes:     2048,
		StorageCompactionThreshold: 3,
	}
}

func peersExcept(ids []sim.NodeID, id sim.NodeID) []sim.NodeID {
	peers := make([]sim.NodeID, 0, len(ids)-1)
	for _, other := range ids {
		if other != id {
			peers = append(peers, other)
		}
	}
	return peers
}

type namedInvariant struct {
	inv  sim.Invariant
	name string
}

func (n namedInvariant) Name() string { return n.name }
func (n namedInvariant) Check(s *sim.Sim) error {
	return n.inv.Check(s)
}

func kvRaftView(s *sim.Sim, id sim.NodeID) (raft.View, bool) {
	node, up := s.Node(id)
	if !up {
		return raft.View{}, false
	}
	v, ok := node.(interface {
		RaftView() (raft.View, bool)
	})
	if !ok {
		panic(fmt.Sprintf("kv: node %d has no RaftView", id))
	}
	return v.RaftView()
}

func kvStorageView(s *sim.Sim, id sim.NodeID) (storage.View, bool) {
	node, up := s.Node(id)
	if !up {
		return storage.View{}, false
	}
	if v, ok := node.(interface {
		StorageMetadataView() storage.View
	}); ok {
		return v.StorageMetadataView(), true
	}
	v, ok := node.(interface{ StorageView() storage.View })
	if !ok {
		panic(fmt.Sprintf("kv: node %d has no StorageView", id))
	}
	return v.StorageView(), true
}

func kvNodeSource(s *sim.Sim, id sim.NodeID) (*kv.Node, bool) {
	node, up := s.Node(id)
	if !up {
		return nil, false
	}
	n, ok := node.(*kv.Node)
	return n, ok
}

// kvChaosState is driver bookkeeping only; it never affects the simulator.
type kvChaosState struct {
	partitioned bool
	isolated    bool
}

func runKVChaos(s *sim.Sim, st *kvChaosState, progress *KVProgress, chaosEnd sim.Tick) error {
	if err := kvChaosAction(s, st, progress); err != nil {
		return err
	}
	next := s.Now() + sim.Tick(s.IntRange(20, 50))
	if next >= chaosEnd {
		return nil
	}
	return s.ScheduleFunc(next, "chaos", func(s *sim.Sim) error {
		return runKVChaos(s, st, progress, chaosEnd)
	})
}

func kvChaosAction(s *sim.Sim, st *kvChaosState, progress *KVProgress) error {
	ids := serverIDs()
	live := serverNodes(s.LiveNodeIDs())
	down := serverNodes(s.DownNodeIDs())

	// Make sure the cluster can always make progress before deciding an
	// action. Never let a crash combine with a partition to leave fewer than
	// three connected replicas.
	if len(live) < 3 {
		for _, id := range down {
			if err := s.Restart(id); err != nil {
				return err
			}
			progress.restarts++
		}
		st.partitioned = false
		st.isolated = false
		return nil
	}

	choice := s.Intn(100)
	switch {
	case choice < 24 && len(down) < 2 && !st.partitioned:
		return kvCrash(s, st, progress)
	case choice < 42 && len(down) > 0:
		if err := s.Restart(down[s.IntRange(0, len(down)-1)]); err != nil {
			return err
		}
		progress.restarts++
		return nil
	case choice < 52 && !st.partitioned && len(down) == 0:
		if err := s.Isolate(live[s.IntRange(0, len(live)-1)]); err != nil {
			return err
		}
		st.isolated = true
		progress.isolations++
		return nil
	case choice < 62 && !st.partitioned && len(down) == 0:
		cut := 2
		if s.Intn(2) == 0 {
			cut = 3
		}
		if err := s.Partition(ids[:cut], ids[cut:]); err != nil {
			return err
		}
		st.partitioned = true
		progress.partitions++
		return nil
	case choice < 72 && (st.partitioned || st.isolated):
		s.HealAll()
		progress.heals++
		st.partitioned = false
		st.isolated = false
		return nil
	case choice < 84:
		if err := s.SetDropPermille(s.IntRange(50, 250)); err != nil {
			return err
		}
		progress.dropChanges++
		return nil
	case choice < 94:
		minLatency := s.IntRange(1, 8)
		if err := s.SetLatency(sim.Tick(minLatency), sim.Tick(minLatency+s.IntRange(0, 7))); err != nil {
			return err
		}
		progress.latencyChanges++
		return nil
	default:
		if err := s.SetDropPermille(0); err != nil {
			return err
		}
		progress.dropChanges++
		if err := s.SetLatency(1, 4); err != nil {
			return err
		}
		progress.latencyChanges++
		return nil
	}
}

func kvCrash(s *sim.Sim, st *kvChaosState, progress *KVProgress) error {
	live := serverNodes(s.LiveNodeIDs())
	if len(live) <= 3 {
		return nil
	}
	// Bias crashes toward nodes in the middle of storage or Raft work so the
	// Rule #7 crash windows are exercised.
	busy := false
	for _, id := range live {
		node, ok := s.Node(id)
		if !ok {
			continue
		}
		kvNode, ok := node.(*kv.Node)
		if !ok {
			continue
		}
		v := kvNode.View()
		if storageMutationPhase(v.StoragePhase) || v.QueuedApplies > 0 || v.PendingResponses > 0 || v.Raft.Busy {
			busy = true
			break
		}
	}
	if !busy && !s.Chance(300) {
		return nil
	}
	if busy && !s.Chance(800) {
		return nil
	}
	// Prefer a node that is actively working.
	candidates := live
	if busy {
		var active []sim.NodeID
		for _, id := range live {
			node, ok := s.Node(id)
			if !ok {
				continue
			}
			kvNode, ok := node.(*kv.Node)
			if !ok {
				continue
			}
			v := kvNode.View()
			if storageMutationPhase(v.StoragePhase) || v.QueuedApplies > 0 || v.PendingResponses > 0 {
				active = append(active, id)
			}
		}
		if len(active) > 0 {
			candidates = active
		}
	}
	victim := candidates[s.IntRange(0, len(candidates)-1)]
	if node, ok := s.Node(victim); ok {
		if kvNode, ok := node.(*kv.Node); ok {
			if storageMutationPhase(kvNode.View().StoragePhase) {
				progress.storagePhaseCrashes++
			}
		}
	}
	if err := s.Crash(victim); err != nil {
		return err
	}
	progress.crashes++
	return nil
}

func storageMutationPhase(p storage.Phase) bool {
	return p >= storage.PhaseWALAppend && p <= storage.PhaseCompactManifestSync
}

func finalizeKV(s *sim.Sim) error {
	s.HealAll()
	if err := s.SetDropPermille(0); err != nil {
		return err
	}
	if err := s.SetLatency(1, 3); err != nil {
		return err
	}
	for _, id := range serverIDs() {
		if !s.IsUp(id) {
			if err := s.Restart(id); err != nil {
				return err
			}
		}
	}
	return nil
}

func verifyKV(s *sim.Sim, clients []*kvClient, history *HistoryRecorder, progress *KVProgress) error {
	if err := progress.Err(); err != nil {
		return fmt.Errorf("kv final check: %w", err)
	}
	nodes := make([]*kv.Node, 0, KVNodeCount)
	var logical uint64
	for _, id := range serverIDs() {
		if !s.IsUp(id) {
			return fmt.Errorf("kv final check: node %d is down", id)
		}
		node, ok := s.Node(id)
		if !ok {
			return fmt.Errorf("kv final check: node %d has no view", id)
		}
		n, ok := node.(*kv.Node)
		if !ok {
			return fmt.Errorf("kv final check: node %d is not a KV node", id)
		}
		nodes = append(nodes, n)
	}
	leaders := 0
	var commit, applied uint64
	for i, n := range nodes {
		v := n.View()
		sv := n.StorageView()
		if !v.StorageReady || !v.GenesisDone || !v.RaftReady || !v.CaughtUp {
			return fmt.Errorf("kv final check: node %d is not ready (storage=%t genesis=%t raft=%t caught=%t)",
				v.ID, v.StorageReady, v.GenesisDone, v.RaftReady, v.CaughtUp)
		}
		if v.Raft.Role == raft.Leader {
			leaders++
		}
		if sv.Recovering || sv.Busy || sv.Phase != storage.PhaseIdle || sv.Inflight || sv.QueueDepth != 0 {
			return fmt.Errorf("kv final check: node %d storage is not idle (recovering=%t busy=%t phase=%s inflight=%t queued=%d)",
				v.ID, sv.Recovering, sv.Busy, sv.Phase, sv.Inflight, sv.QueueDepth)
		}
		if v.StorageApplied != v.DurableIndex || v.StorageApplied != v.RaftApplied {
			return fmt.Errorf("kv final check: node %d watermarks differ durable=%d storage=%d raft=%d",
				v.ID, v.DurableIndex, v.StorageApplied, v.RaftApplied)
		}
		if v.QueuedApplies != 0 || v.PendingResponses != 0 {
			return fmt.Errorf("kv final check: node %d has queued work applies=%d pending=%d",
				v.ID, v.QueuedApplies, v.PendingResponses)
		}
		if i == 0 {
			commit = v.RaftCommit
			applied = v.RaftApplied
			logical = v.LogicalHash
		} else {
			if v.RaftCommit != commit || v.RaftApplied != applied {
				return fmt.Errorf("kv final check: node %d commit/applied %d/%d, want %d/%d",
					v.ID, v.RaftCommit, v.RaftApplied, commit, applied)
			}
			if v.LogicalHash != logical {
				return fmt.Errorf("kv final check: node %d logical hash %016x, want %016x",
					v.ID, v.LogicalHash, logical)
			}
		}
	}
	if leaders != 1 {
		return fmt.Errorf("kv final check: %d leaders, want 1", leaders)
	}
	for _, c := range clients {
		if c.pending != nil {
			return fmt.Errorf("kv final check: client %d still has operation seq %d", c.id, c.pending.seq)
		}
		if c.err != nil {
			return fmt.Errorf("kv final check: client %d: %w", c.id, c.err)
		}
	}
	if len(history.Records()) == 0 {
		return fmt.Errorf("kv final check: no completed client operations")
	}
	return nil
}

func serverIDs() []sim.NodeID {
	ids := make([]sim.NodeID, KVNodeCount)
	for i := range ids {
		ids[i] = sim.NodeID(i + 1)
	}
	return ids
}

// serverNodes keeps only KV replica IDs. Clients are never crashed,
// restarted, isolated, or partitioned by the scenario driver.
func serverNodes(ids []sim.NodeID) []sim.NodeID {
	out := make([]sim.NodeID, 0, len(ids))
	for _, id := range ids {
		if id >= 1 && id <= KVNodeCount {
			out = append(out, id)
		}
	}
	return out
}
