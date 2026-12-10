package scenarios

import (
	"fmt"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

// BankProgress tracks deterministic coverage counters and the first client or
// protocol error. Counters never influence behavior.
type BankProgress struct {
	err error

	crashes, restarts, isolations, partitions, heals int
	dropChanges, latencyChanges                      int
	storagePhaseCrashes                              int

	reads, writes, casAborts, transfers, insufficient int
	retries, notLeader, retryResponses                int
	sent, completed                                   int

	dedupSeen   bool
	maxTerm     uint64
	maxApplied  uint64
	leadersSeen int
}

func (p *BankProgress) fail(err error) {
	if p.err == nil {
		p.err = err
	}
}

func (p *BankProgress) Check(s *sim.Sim) error {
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

// Err returns the first recorded protocol failure.
func (p *BankProgress) Err() error { return p.err }

// Coverage returns the deterministic category counters used by coverage tests.
func (p *BankProgress) Coverage() []CoverageCounter {
	return []CoverageCounter{
		{"crashes", p.crashes},
		{"restarts", p.restarts},
		{"isolations", p.isolations},
		{"partitions", p.partitions},
		{"heals", p.heals},
		{"drop-changes", p.dropChanges},
		{"latency-changes", p.latencyChanges},
		{"storage-phase-crashes", p.storagePhaseCrashes},
		{"reads", p.reads},
		{"writes", p.writes},
		{"cas-aborts", p.casAborts},
		{"transfers", p.transfers},
		{"insufficient", p.insufficient},
		{"retries", p.retries},
		{"not-leader", p.notLeader},
		{"retry-responses", p.retryResponses},
		{"sent", p.sent},
		{"completed", p.completed},
		{"leaders-seen", p.leadersSeen},
	}
}

func (p *BankProgress) describe() string {
	return fmt.Sprintf("bank progress crashes=%d transfers=%d aborts=%d retries=%d completed=%d err=%v",
		p.crashes, p.transfers, p.casAborts, p.retries, p.completed, p.err)
}
