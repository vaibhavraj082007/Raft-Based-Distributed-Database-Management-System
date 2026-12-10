package scenarios

import (
	"fmt"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// KVProgress tracks deterministic coverage counters and the first client or
// Rule #7 error. Counters never influence behavior.
type KVProgress struct {
	err error

	crashes, restarts, isolations, partitions, heals int
	dropChanges, latencyChanges                      int
	storagePhaseCrashes                              int

	writes, reads, deletes, multiOps, casAborts int
	retries, notLeader, retryResponses          int
	sent, completed                             int

	dedupSeen   bool
	maxTerm     uint64
	maxApplied  uint64
	leadersSeen int
}

func (p *KVProgress) fail(err error) {
	if p.err == nil {
		p.err = err
	}
}

// observeResponse is the Rule #7 hook: the durable batch carrying the response
// must already be visible in storage and storage must not be recovering.
func (p *KVProgress) observeResponse(resp kv.Response, view storage.View) {
	if view.Recovering {
		p.fail(fmt.Errorf("response for client %d seq %d sent while storage is recovering",
			resp.ClientID, resp.Seq))
		return
	}
	if view.AppliedIndex < resp.AppliedIndex {
		p.fail(fmt.Errorf("response for client %d seq %d at index %d, storage applied %d",
			resp.ClientID, resp.Seq, resp.AppliedIndex, view.AppliedIndex))
	}
}

func (p *KVProgress) Check(s *sim.Sim) error {
	if p.err != nil {
		return p.err
	}
	for _, id := range s.NodeIDs() {
		node, up := s.Node(id)
		if !up {
			continue
		}
		n, ok := node.(*kv.Node)
		if !ok {
			continue
		}
		v := n.View()
		if v.Raft.Role.String() == "leader" {
			p.leadersSeen++
		}
		if v.Raft.Term > p.maxTerm {
			p.maxTerm = v.Raft.Term
		}
		if v.RaftApplied > p.maxApplied {
			p.maxApplied = v.RaftApplied
		}
		for _, rec := range v.AppliedLog {
			if rec.Duplicate {
				p.dedupSeen = true
				break
			}
		}
	}
	return nil
}

// Err returns the first recorded protocol or Rule #7 failure.
func (p *KVProgress) Err() error { return p.err }

// CoverageCounter is a human-readable excerpt used by coverage tests.
type CoverageCounter struct {
	Name  string
	Count int
}

func (p *KVProgress) Coverage() []CoverageCounter {
	return []CoverageCounter{
		{"crashes", p.crashes},
		{"restarts", p.restarts},
		{"isolations", p.isolations},
		{"partitions", p.partitions},
		{"heals", p.heals},
		{"drop-changes", p.dropChanges},
		{"latency-changes", p.latencyChanges},
		{"storage-phase-crashes", p.storagePhaseCrashes},
		{"writes", p.writes},
		{"reads", p.reads},
		{"deletes", p.deletes},
		{"multi-ops", p.multiOps},
		{"cas-aborts", p.casAborts},
		{"retries", p.retries},
		{"not-leader", p.notLeader},
		{"retry-responses", p.retryResponses},
		{"sent", p.sent},
		{"completed", p.completed},
		{"leaders-seen", p.leadersSeen},
	}
}
