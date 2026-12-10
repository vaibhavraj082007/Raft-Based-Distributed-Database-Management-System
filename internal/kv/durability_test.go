package kv

import (
	"fmt"
	"testing"

	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

func TestKVResponseAfterSync(t *testing.T) {
	cfg := singleKVConfig()
	cfg.TrackApplied = true
	var violations []string
	cfg.ObserveResponse = func(resp Response, view storage.View) {
		if view.Recovering {
			violations = append(violations, "storage recovering")
		}
		if view.AppliedIndex < resp.AppliedIndex {
			violations = append(violations, fmt.Sprintf("storage applied %d < response index %d",
				view.AppliedIndex, resp.AppliedIndex))
		}
		if resp.AppliedIndex == 0 {
			violations = append(violations, "response without an applied index")
		}
	}
	requests := []Request{
		{Kind: RequestBatch, ClientID: 2, Seq: 1, Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("one")}}},
		{Kind: RequestBatch, ClientID: 2, Seq: 2, Ops: []Op{{Kind: OpPut, Key: []byte("b"), Value: []byte("two")}}},
	}
	s, client, err := newKVTestSim(t, 11, cfg, requests)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(400); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(violations) != 0 {
		t.Fatalf("Rule #7 violations: %v", violations)
	}
	if len(client.responses) != 2 {
		t.Fatalf("responses = %d, want 2", len(client.responses))
	}
}

// crashWhenPending crashes the KV node on the first tick where an applied
// command is waiting for storage durability.
func crashWhenPending(t *testing.T, s *sim.Sim, at, until sim.Tick) {
	t.Helper()
	if err := s.ScheduleFunc(at, "crash-pending", func(s *sim.Sim) error {
		return crashPendingStep(s, until)
	}); err != nil {
		t.Fatalf("schedule crash: %v", err)
	}
}

func crashPendingStep(s *sim.Sim, until sim.Tick) error {
	node, up := s.Node(1)
	if up {
		n := node.(*Node)
		v := n.View()
		if v.PendingResponses > 0 && v.StorageApplied < v.RaftApplied {
			return s.Crash(1)
		}
	}
	next := s.Now() + 1
	if next > until {
		return nil
	}
	return s.ScheduleFunc(next, "crash-pending", func(s *sim.Sim) error {
		return crashPendingStep(s, until)
	})
}

func TestKVCrashBeforeSyncNoReply(t *testing.T) {
	cfg := singleKVConfig()
	cfg.TrackApplied = true
	put := Request{Kind: RequestBatch, ClientID: 2, Seq: 1,
		Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("durable")}}}
	s, client, err := newKVTestSimWith(t, 12, cfg, []Request{put}, 8, 70)
	if err != nil {
		t.Fatal(err)
	}
	crashWhenPending(t, s, 72, 200)
	if err := s.ScheduleFunc(210, "restart", func(s *sim.Sim) error {
		if s.IsUp(1) {
			return nil
		}
		return s.Restart(1)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(600); err != nil {
		t.Fatalf("run: %v", err)
	}
	if client.sends < 2 {
		t.Fatalf("client sends = %d, want at least 2 (crash should force a retry)", client.sends)
	}
	if len(client.errors) != 0 {
		t.Fatalf("client errors: %v", client.errors)
	}
	if len(client.responses) != 1 {
		t.Fatalf("responses = %d, want exactly 1 after retry", len(client.responses))
	}
	if client.responses[0].Status != StatusOK {
		t.Fatalf("response = %+v", client.responses[0])
	}
	node, _ := s.Node(1)
	n := node.(*Node)
	nonDuplicate := 0
	for _, rec := range n.appliedLog {
		if rec.Request.Seq == put.Seq && !rec.Duplicate {
			nonDuplicate++
		}
	}
	if nonDuplicate != 1 {
		t.Fatalf("non-duplicate applications = %d, want 1", nonDuplicate)
	}
	if got := string(n.View().UserKV["a"]); got != "durable" {
		t.Fatalf("final value = %q", got)
	}
}

func TestKVCrashAfterSyncCachedReply(t *testing.T) {
	cfg := singleKVConfig()
	cfg.TrackApplied = true
	put := Request{Kind: RequestBatch, ClientID: 2, Seq: 1,
		Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("once")}}}
	s, client, err := newKVTestSimWith(t, 13, cfg, []Request{put, put}, 1, 40)
	if err != nil {
		t.Fatal(err)
	}
	client.postDelay = 60
	if err := s.ScheduleFunc(50, "crash", func(s *sim.Sim) error {
		if !s.IsUp(1) {
			return nil
		}
		return s.Crash(1)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.ScheduleFunc(100, "restart", func(s *sim.Sim) error {
		if s.IsUp(1) {
			return nil
		}
		return s.Restart(1)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(600); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(client.responses) != 2 {
		t.Fatalf("responses = %d, want 2", len(client.responses))
	}
	if client.responses[0].Status != StatusOK || client.responses[1].Status != StatusOK {
		t.Fatalf("statuses = %s/%s", client.responses[0].Status, client.responses[1].Status)
	}
	node, _ := s.Node(1)
	n := node.(*Node)
	var first, duplicate int
	for _, rec := range n.appliedLog {
		if rec.Request.Seq != put.Seq {
			continue
		}
		if rec.Duplicate {
			duplicate++
		} else {
			first++
		}
	}
	if first > 1 || duplicate < 1 {
		t.Fatalf("applied first/duplicate in final incarnation = %d/%d, want at most one first and at least one duplicate", first, duplicate)
	}
	rec, ok := n.dedup[ClientSeq{ClientID: put.ClientID, Seq: put.Seq}]
	if !ok {
		t.Fatal("durable dedup record missing after restart")
	}
	if rec.Status != StatusOK {
		t.Fatalf("dedup record = %+v", rec)
	}
	sv := n.StorageView()
	if sv.AppliedIndex == 0 || sv.Recovering {
		t.Fatalf("storage view = %+v", sv)
	}
	if got := n.View().UserKV["a"]; string(got) != "once" {
		t.Fatalf("final value = %q", got)
	}
}

func TestKVRecoveryResumesAtDurableIndex(t *testing.T) {
	cfg := singleKVConfig()
	cfg.TrackApplied = true
	requests := []Request{
		{Kind: RequestBatch, ClientID: 2, Seq: 1, Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("1")}}},
		{Kind: RequestGet, ClientID: 2, Seq: 2, Key: []byte("a")},
	}
	s, client, err := newKVTestSimWith(t, 14, cfg, requests, 1, 40)
	if err != nil {
		t.Fatal(err)
	}
	client.postDelay = 40
	var durableAtCrash uint64
	if err := s.ScheduleFunc(80, "capture-crash", func(s *sim.Sim) error {
		node, up := s.Node(1)
		if !up {
			return nil
		}
		n := node.(*Node)
		durableAtCrash = n.View().StorageApplied
		return s.Crash(1)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.ScheduleFunc(140, "restart", func(s *sim.Sim) error {
		if s.IsUp(1) {
			return nil
		}
		return s.Restart(1)
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(600); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(client.responses) != 2 {
		t.Fatalf("responses = %d, want 2", len(client.responses))
	}
	if !client.responses[1].Found || string(client.responses[1].Value) != "1" {
		t.Fatalf("get after recovery = %+v", client.responses[1])
	}
	node, _ := s.Node(1)
	n := node.(*Node)
	v := n.View()
	if v.StorageApplied < durableAtCrash {
		t.Fatalf("storage applied regressed across restart: %d -> %d", durableAtCrash, v.StorageApplied)
	}
	if v.DurableIndex != v.StorageApplied {
		t.Fatalf("durable watermark %d, storage applied %d", v.DurableIndex, v.StorageApplied)
	}
}

func TestKVTagDomains(t *testing.T) {
	if got, tag := decodeTag(encodeTag(tagDomainRaft, 42)); got != tagDomainRaft || tag != 42 {
		t.Fatalf("raft tag round trip = %d/%d", got, tag)
	}
	if got, tag := decodeTag(encodeTag(tagDomainStorage, tagPayloadMask)); got != tagDomainStorage || tag != tagPayloadMask {
		t.Fatalf("storage tag round trip = %d/%d", got, tag)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("oversized tag did not panic")
			}
		}()
		encodeTag(tagDomainRaft, tagPayloadMask+1)
	}()

	env := &subEnv{prefix: "raft/"}
	ev := env.filterIO(sim.IOEvent{
		Op:   sim.IOList,
		Data: []byte("raft/raft.meta\t12\nstore/MANIFEST\t34\nother\t56\nraft/raft.log\t78\n"),
	})
	if got := string(ev.Data); got != "raft.meta\t12\nraft.log\t78\n" {
		t.Fatalf("filtered list = %q", got)
	}
}
