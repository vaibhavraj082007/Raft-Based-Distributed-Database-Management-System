package kv

import (
	"strings"
	"testing"

	"raftkv/internal/raft"
	"raftkv/internal/sim"
)

func fakeNodeSource(n *Node) NodeSource {
	return func(_ *sim.Sim, id sim.NodeID) (*Node, bool) {
		if id != n.id {
			return nil, false
		}
		return n, true
	}
}

func runSingleKVNode(t *testing.T, seed uint64) (*sim.Sim, *Node) {
	t.Helper()
	cfg := singleKVConfig()
	cfg.TrackApplied = true
	requests := []Request{
		{Kind: RequestBatch, ClientID: 2, Seq: 1,
			Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("one")}}},
	}
	s, _, err := newKVTestSim(t, seed, cfg, requests)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(300); err != nil {
		t.Fatalf("run: %v", err)
	}
	node, up := s.Node(1)
	if !up {
		t.Fatal("node 1 is down")
	}
	return s, node.(*Node)
}

func TestKVAppliedCatchesDurableRegression(t *testing.T) {
	s, n := runSingleKVNode(t, 21)
	v := n.View()
	inv := &appliedInvariant{
		source:      fakeNodeSource(n),
		lastDurable: map[sim.NodeID]uint64{n.id: v.StorageApplied + 1},
		marker:      make(map[sim.NodeID]uint64),
	}
	err := inv.Check(s)
	if err == nil || !strings.Contains(err.Error(), "applied index went backwards") {
		t.Fatalf("err = %v, want durable regression", err)
	}
}

func TestKVAppliedCatchesResponseBeforeSync(t *testing.T) {
	s, n := runSingleKVNode(t, 22)
	v := n.View()
	if v.StorageApplied == 0 {
		t.Fatal("storage applied index is zero")
	}
	old := n.durableIndex
	n.durableIndex = v.StorageApplied + 1
	defer func() { n.durableIndex = old }()
	inv := NewAppliedInvariant(fakeNodeSource(n))
	err := inv.Check(s)
	if err == nil || !strings.Contains(err.Error(), "durable watermark") {
		t.Fatalf("err = %v, want response-before-sync", err)
	}
}

func TestKVPipelineCatchesApplyGap(t *testing.T) {
	s, n := runSingleKVNode(t, 23)
	v := n.View()
	n.applyQueue = []raft.Entry{{Index: v.StorageApplied + 2}}
	inv := NewPipelineInvariant(fakeNodeSource(n))
	err := inv.Check(s)
	if err == nil || !strings.Contains(err.Error(), "apply queue entry") {
		t.Fatalf("err = %v, want apply gap", err)
	}
}

func TestKVDedupCatchesConflictingFingerprint(t *testing.T) {
	s, n := runSingleKVNode(t, 24)
	cs := ClientSeq{ClientID: 2, Seq: 1}
	rec, ok := n.dedup[cs]
	if !ok {
		t.Fatalf("dedup record %+v is missing", cs)
	}
	rec.Fingerprint ^= 0x9e3779b97f4a7c15
	n.dedup[cs] = rec
	inv := NewDedupInvariant(fakeNodeSource(n))
	err := inv.Check(s)
	if err == nil || !strings.Contains(err.Error(), "dedup fingerprint") {
		t.Fatalf("err = %v, want fingerprint mismatch", err)
	}
}

func TestKVDedupCatchesReappliedMutation(t *testing.T) {
	s, n := runSingleKVNode(t, 25)
	if len(n.appliedLog) == 0 {
		t.Fatal("applied log is empty")
	}
	first := n.appliedLog[0]
	reapplied := first
	reapplied.Index = first.Index + 1
	n.appliedLog = append(n.appliedLog, reapplied)
	inv := NewDedupInvariant(fakeNodeSource(n))
	err := inv.Check(s)
	if err == nil || !strings.Contains(err.Error(), "applied twice") {
		t.Fatalf("err = %v, want a re-applied mutation", err)
	}
}
