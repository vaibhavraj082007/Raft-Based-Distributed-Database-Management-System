package scenarios

import (
	"fmt"

	"raftkv/internal/kv"
	"raftkv/internal/raft"
	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// Stage 4 bank scenario constants.
const (
	BankScenario       = "bank"
	BankNodeCount      = 5
	BankClientCount    = 4
	BankAccountCount   = 100
	BankInitialBalance = 1000
	BankTotal          = 100000

	BankChaosStart = sim.Tick(120)
	BankChaosEnd   = sim.Tick(350)
	BankClientStop = sim.Tick(450)
	BankFinalize   = sim.Tick(500)
	BankFinalCheck = sim.Tick(600)
	DefaultBankEnd = sim.Tick(650)
)

// BankRun owns one bank scenario run and the records the tests inspect after it
// finishes. It is returned by NewBankScenario; the CLI only uses Sim.
type BankRun struct {
	Sim       *sim.Sim
	History   *HistoryRecorder
	Progress  *BankProgress
	Transfers *TransferRecorder

	clients []*bankClient
}

// NewBank builds the 5-node bank scenario for the CLI.
func NewBank(cfg sim.Config, end sim.Tick) (*sim.Sim, error) {
	run, err := NewBankScenario(cfg, end)
	if err != nil {
		return nil, err
	}
	return run.Sim, nil
}

// NewBankScenario builds the 5-node bank scenario, starts it, and schedules the
// chaos driver and finalizer.
func NewBankScenario(cfg sim.Config, end sim.Tick) (*BankRun, error) {
	if end < 0 {
		return nil, fmt.Errorf("scenarios: bank end tick must be >= 0, got %d", end)
	}
	if cfg.Scenario == "" {
		cfg.Scenario = BankScenario
	}
	s, err := sim.New(cfg)
	if err != nil {
		return nil, err
	}

	ids := bankServerIDs()
	clientIDs := make([]sim.NodeID, BankClientCount)
	for i := range clientIDs {
		clientIDs[i] = sim.NodeID(BankNodeCount + 1 + i)
	}
	accounts := make([]string, BankAccountCount)
	for i := range accounts {
		accounts[i] = bankAccountKey(i)
	}

	history := &HistoryRecorder{}
	progress := &BankProgress{}
	transfers := NewTransferRecorder()
	recorder := raft.NewApplyRecorder(ids)
	nodeCfg := bankNodeConfig(ids)
	nodeCfg.InitialState = bankInitialState()

	for _, id := range ids {
		nodeID := id
		cfg := nodeCfg
		cfg.ID = nodeID
		cfg.Peers = peersExcept(ids, nodeID)
		cfg.TrackApplied = true
		cfg.ObserveApply = func(entry raft.Entry) { recorder.Apply(nodeID, entry) }
		if err := s.AddNode(nodeID, kv.NewFactory(cfg)); err != nil {
			return nil, err
		}
	}

	run := &BankRun{Sim: s, History: history, Progress: progress, Transfers: transfers}
	for i, id := range clientIDs {
		client := &bankClient{
			id:       id,
			index:    i,
			accounts: accounts,
			servers:  append([]sim.NodeID(nil), ids...),
			stop:     BankClientStop,
			history:  history,
			progress: progress,
			ledger:   transfers,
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
	s.RegisterInvariant(NewBankConservationInvariant(nil))
	s.RegisterInvariant(NewBankLedgerInvariant(nil, transfers))
	s.RegisterInvariant(sim.NewInvariant("bank.progress", progress.Check))
	s.RegisterInvariant(NewBankConvergenceInvariant(BankFinalCheck))

	if err := s.Start(); err != nil {
		return nil, err
	}

	chaos := &bankChaosState{}
	if BankChaosEnd > BankChaosStart {
		if err := s.ScheduleFunc(BankChaosStart, "chaos", func(s *sim.Sim) error {
			return runBankChaos(s, chaos, progress, BankChaosEnd)
		}); err != nil {
			return nil, err
		}
		if err := s.ScheduleFunc(BankChaosEnd, "chaos-heal", func(s *sim.Sim) error {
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
	if err := s.ScheduleFunc(BankFinalize, "finalize", finalizeBank); err != nil {
		return nil, err
	}
	if err := s.ScheduleFunc(BankFinalCheck, "verify", func(s *sim.Sim) error {
		return verifyBank(s, run.clients, history, progress, transfers)
	}); err != nil {
		return nil, err
	}
	return run, nil
}

func bankNodeConfig(ids []sim.NodeID) kv.Config {
	cfg := kvNodeConfig(ids)
	cfg.StorageFlushEntries = 16
	cfg.StorageFlushBytes = 2048
	cfg.StorageWALSegmentBytes = 4096
	cfg.StorageCompactionThreshold = 4
	return cfg
}

func bankServerIDs() []sim.NodeID {
	ids := make([]sim.NodeID, BankNodeCount)
	for i := range ids {
		ids[i] = sim.NodeID(i + 1)
	}
	return ids
}

func bankServerNodes(ids []sim.NodeID) []sim.NodeID {
	out := make([]sim.NodeID, 0, len(ids))
	for _, id := range ids {
		if id >= 1 && id <= BankNodeCount {
			out = append(out, id)
		}
	}
	return out
}

// bankChaosState is driver bookkeeping only; it never affects the simulator.
type bankChaosState struct {
	partitioned bool
	isolated    bool
	since       sim.Tick
	crashed     bool
}

func runBankChaos(s *sim.Sim, st *bankChaosState, progress *BankProgress, chaosEnd sim.Tick) error {
	if err := bankChaosAction(s, st, progress); err != nil {
		return err
	}
	next := s.Now() + sim.Tick(s.IntRange(20, 50))
	if next >= chaosEnd {
		return nil
	}
	return s.ScheduleFunc(next, "chaos", func(s *sim.Sim) error {
		return runBankChaos(s, st, progress, chaosEnd)
	})
}

func bankChaosAction(s *sim.Sim, st *bankChaosState, progress *BankProgress) error {
	ids := bankServerIDs()
	live := bankServerNodes(s.LiveNodeIDs())
	down := bankServerNodes(s.DownNodeIDs())

	// Keep at least three replicas alive before deciding an action, and never
	// combine a crash with a partition that leaves fewer than three connected.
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

	// Guarantee at least one crash so every bank run, including the seed-42
	// golden trace, exercises a restart and recovery.
	if !st.crashed {
		st.crashed = true
		if err := bankCrash(s, progress, true); err != nil {
			return err
		}
		return nil
	}

	// Bound every partition and isolation so a lagging follower still has time
	// to catch up before the client workload stops.
	if (st.partitioned || st.isolated) && s.Now()-st.since >= 60 {
		s.HealAll()
		progress.heals++
		st.partitioned = false
		st.isolated = false
		return nil
	}

	// Stop injecting new faults well before BankChaosEnd so the cluster is
	// connected and every follower is caught up before client traffic ends.
	if s.Now() >= BankChaosEnd-50 {
		healed := false
		if st.partitioned || st.isolated {
			s.HealAll()
			progress.heals++
			st.partitioned = false
			st.isolated = false
			healed = true
		}
		for _, id := range down {
			if err := s.Restart(id); err != nil {
				return err
			}
			progress.restarts++
			healed = true
		}
		if healed {
			if err := s.SetDropPermille(0); err != nil {
				return err
			}
			progress.dropChanges++
			if err := s.SetLatency(1, 3); err != nil {
				return err
			}
			progress.latencyChanges++
		}
		return nil
	}

	choice := s.Intn(100)
	switch {
	case choice < 24 && len(down) < 2 && !st.partitioned:
		return bankCrash(s, progress, false)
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
		st.since = s.Now()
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
		st.since = s.Now()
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

func bankCrash(s *sim.Sim, progress *BankProgress, force bool) error {
	live := bankServerNodes(s.LiveNodeIDs())
	if len(live) <= 3 {
		return nil
	}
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
	if !force {
		if !busy && !s.Chance(300) {
			return nil
		}
		if busy && !s.Chance(800) {
			return nil
		}
	}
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
	return s.ScheduleFunc(s.Now()+sim.Tick(s.IntRange(50, 70)), "chaos-restart", func(s *sim.Sim) error {
		if s.IsUp(victim) {
			return nil
		}
		if err := s.Restart(victim); err != nil {
			return err
		}
		progress.restarts++
		return nil
	})
}

func finalizeBank(s *sim.Sim) error {
	s.HealAll()
	if err := s.SetDropPermille(0); err != nil {
		return err
	}
	if err := s.SetLatency(1, 3); err != nil {
		return err
	}
	for _, id := range bankServerIDs() {
		if !s.IsUp(id) {
			if err := s.Restart(id); err != nil {
				return err
			}
		}
	}
	return nil
}

func verifyBank(s *sim.Sim, clients []*bankClient, history *HistoryRecorder, progress *BankProgress, transfers *TransferRecorder) error {
	if err := progress.Err(); err != nil {
		return fmt.Errorf("bank final check: %w", err)
	}
	views, err := bankConvergenceViews(s)
	if err != nil {
		return fmt.Errorf("bank final check: %w", err)
	}
	if err := CheckBankConvergence(views); err != nil {
		return fmt.Errorf("bank final check: %w", err)
	}
	for _, view := range views {
		node, ok := s.Node(view.ID)
		if !ok {
			return fmt.Errorf("bank final check: node %d is down", view.ID)
		}
		n := node.(*kv.Node)
		v := n.View()
		sv := n.StorageView()
		if err := checkBankConservationState(v.UserKV); err != nil {
			return fmt.Errorf("bank final check: node %d logical: %w", view.ID, err)
		}
		if err := checkBankLedgerState(v.UserKV); err != nil {
			return fmt.Errorf("bank final check: node %d logical ledger: %w", view.ID, err)
		}
		durable := bankUserState(sv)
		if err := checkBankConservationState(durable); err != nil {
			return fmt.Errorf("bank final check: node %d durable: %w", view.ID, err)
		}
		if err := checkBankLedgerState(durable); err != nil {
			return fmt.Errorf("bank final check: node %d durable ledger: %w", view.ID, err)
		}
		if got, want := bankUserHash(durable), bankUserHash(v.UserKV); got != want {
			return fmt.Errorf("bank final check: node %d durable hash %016x, logical hash %016x",
				view.ID, got, want)
		}
		if err := checkBankLedgerMatchesRecorder(durable, transfers); err != nil {
			return fmt.Errorf("bank final check: node %d: %w", view.ID, err)
		}
	}
	for _, c := range clients {
		if c.pending != nil {
			return fmt.Errorf("bank final check: client %d still has operation seq %d", c.id, c.pending.seq)
		}
		if c.err != nil {
			return fmt.Errorf("bank final check: client %d: %w", c.id, c.err)
		}
	}
	if len(history.Records()) == 0 {
		return fmt.Errorf("bank final check: no completed client operations")
	}
	if transfers.Len() == 0 {
		return fmt.Errorf("bank final check: no successful transfers")
	}
	if transfers.Len() != progress.transfers {
		return fmt.Errorf("bank final check: %d transfer records, progress counted %d",
			transfers.Len(), progress.transfers)
	}
	return nil
}
