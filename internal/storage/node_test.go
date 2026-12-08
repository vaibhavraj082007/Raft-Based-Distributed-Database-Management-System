package storage

import (
	"bytes"
	"strings"
	"testing"

	"raftkv/internal/sim"
)

func TestWriteAckAfterSync(t *testing.T) {
	env := newTestEnv(1)
	n := bootTestNode(t, env, NewFactory(Config{}))

	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	if got := env.pending(); got != 1 {
		t.Fatalf("pending I/O after request = %d, want 1", got)
	}
	if len(env.sent) != 0 {
		t.Fatalf("node responded before append completed")
	}
	v := n.View()
	if !v.Busy || v.Phase != PhaseWALAppend {
		t.Fatalf("view busy=%v phase=%s, want true/%s", v.Busy, v.Phase, PhaseWALAppend)
	}

	env.completeNext(t, n) // append completion
	v = n.View()
	if !v.Busy || v.Phase != PhaseWALSync {
		t.Fatalf("view busy=%v phase=%s, want true/%s", v.Busy, v.Phase, PhaseWALSync)
	}
	if len(env.sent) != 0 {
		t.Fatalf("node responded before sync completed")
	}

	env.completeNext(t, n) // sync completion
	if env.pending() != 0 {
		t.Fatalf("pending I/O after sync = %d, want 0", env.pending())
	}
	responses := env.decodeResponses(t)
	if len(responses) != 1 {
		t.Fatalf("responses = %d, want 1", len(responses))
	}
	resp := responses[0]
	if resp.Kind != ResponseWrite || resp.RequestID != 1 || resp.BatchSeq != 1 {
		t.Fatalf("response = %+v, want write request 1 seq 1", resp)
	}
	v = n.View()
	if v.Busy || v.Phase != PhaseIdle {
		t.Fatalf("view busy=%v phase=%s, want false/%s", v.Busy, v.Phase, PhaseIdle)
	}
	if got := string(v.KV["a"].Value); got != "1" {
		t.Fatalf("KV[a] = %q, want %q", got, "1")
	}
	if v.LastDurableSeq != 1 || v.LastAppliedSeq != 1 || v.NextBatchSeq != 2 {
		t.Fatalf("sequences = durable %d applied %d next %d, want 1/1/2",
			v.LastDurableSeq, v.LastAppliedSeq, v.NextBatchSeq)
	}
	if len(env.file("wal-000001.log", true)) == 0 {
		t.Fatalf("WAL segment was not durable after sync")
	}
}

func TestCrashBeforeAppend(t *testing.T) {
	env := newTestEnv(1)
	factory := NewFactory(Config{})
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	if n.View().Phase != PhaseWALAppend {
		t.Fatalf("phase = %s, want %s", n.View().Phase, PhaseWALAppend)
	}

	env.crash()
	n = bootTestNode(t, env, factory)
	v := n.View()
	if len(v.KV) != 0 {
		t.Fatalf("KV after crash = %v, want empty", v.KV)
	}
	if v.NextBatchSeq != 1 || v.LastDurableSeq != 0 {
		t.Fatalf("sequences after crash = next %d durable %d, want 1/0",
			v.NextBatchSeq, v.LastDurableSeq)
	}
	if len(env.decodeResponses(t)) != 0 {
		t.Fatalf("client received a response for an unacknowledged batch")
	}
}

func TestCrashBeforeSync(t *testing.T) {
	env := newTestEnv(1)
	factory := NewFactory(Config{})
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	env.completeNext(t, n) // append completes, sync is in flight
	if n.View().Phase != PhaseWALSync {
		t.Fatalf("phase = %s, want %s", n.View().Phase, PhaseWALSync)
	}

	env.crash()
	n = bootTestNode(t, env, factory)
	if len(n.View().KV) != 0 {
		t.Fatalf("KV after crash = %v, want empty", n.View().KV)
	}
	if len(env.decodeResponses(t)) != 0 {
		t.Fatalf("client received a response for an unsynced batch")
	}
}

func TestCrashAfterSyncPreservesBatch(t *testing.T) {
	env := newTestEnv(1)
	factory := NewFactory(Config{})
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 9, putOp("a", "1"), deleteOp("b")))
	env.completeAll(t, n)
	responses := env.decodeResponses(t)
	if len(responses) != 1 || responses[0].Kind != ResponseWrite {
		t.Fatalf("responses = %+v, want one write ack", responses)
	}

	env.crash()
	n = bootTestNode(t, env, factory)
	v := n.View()
	if got := string(v.KV["a"].Value); got != "1" {
		t.Fatalf("KV[a] = %q after restart, want %q", got, "1")
	}
	if _, ok := v.KV["b"]; ok {
		t.Fatalf("deleted key b survived restart")
	}
	if v.AppliedIndex != 9 {
		t.Fatalf("applied index = %d, want 9", v.AppliedIndex)
	}
	if v.LastDurableSeq != 1 || v.NextBatchSeq != 2 {
		t.Fatalf("sequences = durable %d next %d, want 1/2", v.LastDurableSeq, v.NextBatchSeq)
	}
	if v.Incarnation != 2 {
		t.Fatalf("incarnation = %d, want 2", v.Incarnation)
	}
}

func TestEmptyValueIsLiveAndTombstoneDeletes(t *testing.T) {
	env := newTestEnv(1)
	factory := NewFactory(Config{})
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 0, Op{Kind: OpPut, Key: []byte("empty"), Value: []byte{}}))
	env.completeAll(t, n)

	e, ok := n.View().KV["empty"]
	if !ok {
		t.Fatalf("empty value key is missing from KV")
	}
	if e.Value == nil || len(e.Value) != 0 {
		t.Fatalf("empty value = %#v, want non-nil zero-length slice", e.Value)
	}

	sendTestRequest(t, n, 2, getReq(2, "empty"))
	env.completeAll(t, n)
	responses := env.decodeResponses(t)
	if len(responses) != 2 {
		t.Fatalf("responses = %d, want 2", len(responses))
	}
	if !responses[1].Found || responses[1].Value == nil || len(responses[1].Value) != 0 {
		t.Fatalf("get empty = %+v, want found with non-nil empty value", responses[1])
	}

	env.crash()
	n = bootTestNode(t, env, factory)
	if e, ok := n.View().KV["empty"]; !ok || e.Value == nil {
		t.Fatalf("empty value did not survive restart: %#v, %v", e, ok)
	}

	sendTestRequest(t, n, 2, writeReq(3, 0, deleteOp("empty")))
	env.completeAll(t, n)
	sendTestRequest(t, n, 2, getReq(4, "empty"))
	env.completeAll(t, n)
	responses = env.decodeResponses(t)
	last := responses[len(responses)-1]
	if last.Found {
		t.Fatalf("get after delete = %+v, want not found", last)
	}
	if _, ok := n.View().KV["empty"]; ok {
		t.Fatalf("deleted key still present in KV")
	}
}

func TestAppliedIndexAtomicWithBatch(t *testing.T) {
	env := newTestEnv(1)
	factory := NewFactory(Config{})
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 7, putOp("a", "1"), putOp("b", "2")))
	env.completeAll(t, n)
	if n.View().AppliedIndex != 7 {
		t.Fatalf("applied index = %d, want 7", n.View().AppliedIndex)
	}

	env.crash()
	n = bootTestNode(t, env, factory)
	v := n.View()
	if v.AppliedIndex != 7 {
		t.Fatalf("recovered applied index = %d, want 7", v.AppliedIndex)
	}
	if len(v.KV) != 2 {
		t.Fatalf("recovered KV = %v, want two keys", v.KV)
	}

	sendTestRequest(t, n, 2, writeReq(2, 7, putOp("c", "3")))
	env.completeAll(t, n)
	responses := env.decodeResponses(t)
	last := responses[len(responses)-1]
	if last.Kind != ResponseError {
		t.Fatalf("stale applied index response = %+v, want an error", last)
	}

	sendTestRequest(t, n, 2, writeReq(3, 8, putOp("c", "3")))
	env.completeAll(t, n)
	if n.View().AppliedIndex != 8 {
		t.Fatalf("applied index = %d, want 8", n.View().AppliedIndex)
	}
}

func TestGetDuringRecoveryQueued(t *testing.T) {
	env := newTestEnv(1)
	factory := NewFactory(Config{})
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	env.completeAll(t, n)

	env.crash()
	node := factory(env)
	n = node.(*Node)
	n.Start()
	// List is in flight; the read must wait for recovery.
	sendTestRequest(t, n, 2, getReq(2, "a"))
	if got := len(env.decodeResponses(t)); got != 1 {
		t.Fatalf("responses before recovery = %d, want 1 (the old write ack)", got)
	}
	if got := len(n.queue); got != 1 {
		t.Fatalf("queued requests = %d, want 1", got)
	}
	env.completeAll(t, n)
	responses := env.decodeResponses(t)
	last := responses[len(responses)-1]
	if last.Kind != ResponseGet || !last.Found || string(last.Value) != "1" {
		t.Fatalf("queued get response = %+v, want found a=1", last)
	}
}

func TestWriteQueueFIFO(t *testing.T) {
	env := newTestEnv(1)
	node := NewFactory(Config{})(env)
	n := node.(*Node)
	n.Start() // List in flight; writes queue behind recovery.
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	sendTestRequest(t, n, 2, writeReq(2, 0, putOp("b", "2")))
	if got := len(n.queue); got != 2 {
		t.Fatalf("queued requests = %d, want 2", got)
	}
	env.completeAll(t, n)
	responses := env.decodeResponses(t)
	if len(responses) != 2 {
		t.Fatalf("responses = %d, want 2", len(responses))
	}
	if responses[0].BatchSeq != 1 || responses[1].BatchSeq != 2 {
		t.Fatalf("batch sequences = %d,%d, want 1,2", responses[0].BatchSeq, responses[1].BatchSeq)
	}
	v := n.View()
	if len(v.KV) != 2 {
		t.Fatalf("KV = %v, want two keys", v.KV)
	}
	if v.NextBatchSeq != 3 {
		t.Fatalf("next batch sequence = %d, want 3", v.NextBatchSeq)
	}
}

func TestOnDurableOrdering(t *testing.T) {
	env := newTestEnv(1)
	var calls []Batch
	var n *Node
	cfg := Config{OnDurable: func(batch Batch) {
		if len(env.sent) != len(calls) {
			t.Errorf("OnDurable saw %d responses for %d prior batches", len(env.sent), len(calls))
		}
		for _, op := range batch.Ops {
			if op.Kind == OpPut {
				if _, ok := n.View().KV[string(op.Key)]; !ok {
					t.Errorf("OnDurable ran before applying key %q", op.Key)
				}
			}
		}
		calls = append(calls, cloneBatch(batch))
	}}
	factory := NewFactory(cfg)
	n = bootTestNode(t, env, factory)

	sendTestRequest(t, n, 2, writeReq(1, 1, putOp("a", "1")))
	env.completeAll(t, n)
	sendTestRequest(t, n, 2, writeReq(2, 2, putOp("b", "2")))
	env.completeAll(t, n)
	if len(calls) != 2 {
		t.Fatalf("OnDurable calls = %d, want 2", len(calls))
	}
	if calls[0].AppliedIndex != 1 || calls[1].AppliedIndex != 2 {
		t.Fatalf("OnDurable applied indices = %d,%d, want 1,2",
			calls[0].AppliedIndex, calls[1].AppliedIndex)
	}

	env.crash()
	n = bootTestNode(t, env, factory)
	if len(calls) != 2 {
		t.Fatalf("OnDurable was called during replay: calls = %d, want 2", len(calls))
	}
}

func TestStaleTagPanics(t *testing.T) {
	env := newTestEnv(1)
	n := bootTestNode(t, env, NewFactory(Config{}))
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	stale := env.issued[0]
	env.completeAll(t, n)
	if stale.op != sim.IOAppend || stale.tag == 0 {
		t.Fatalf("stale operation = %+v, want a tagged append", stale)
	}
	msg := mustPanic(t, "stale tag", func() {
		node := n
		node.HandleIO(sim.IOEvent{Tag: stale.tag, Op: sim.IOAppend})
	})
	if !strings.Contains(msg, "want") {
		t.Fatalf("panic = %q, want a tag mismatch diagnostic", msg)
	}
	if got := len(n.View().KV); got != 1 {
		t.Fatalf("KV entries = %d after stale completion, want 1", got)
	}
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	cfg := normalizeConfig(Config{})
	if cfg.FlushBytes != defaultFlushBytes || cfg.FlushEntries != defaultFlushEntries ||
		cfg.WALSegmentBytes != defaultWALSegmentBytes ||
		cfg.CompactionThreshold != defaultCompactionThreshold ||
		cfg.MaxBatchOps != globalMaxBatchOps || cfg.MaxKeyBytes != globalMaxKeyBytes ||
		cfg.MaxValueBytes != globalMaxValueBytes {
		t.Fatalf("normalized config = %+v, want defaults", cfg)
	}
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("validateConfig(defaults): %v", err)
	}

	bad := []Config{
		{FlushBytes: -1},
		{FlushEntries: -1},
		{WALSegmentBytes: -1},
		{WALSegmentBytes: maxWALSegmentBytes + 1},
		{CompactionThreshold: -1},
		{MaxBatchOps: globalMaxBatchOps + 1},
		{MaxKeyBytes: globalMaxKeyBytes + 1},
		{MaxValueBytes: globalMaxValueBytes + 1},
	}
	for _, c := range bad {
		c := c
		mustPanic(t, "invalid config", func() { NewFactory(c) })
	}
	NewFactory(Config{}) // must not panic
}

func TestPhaseCountsCoverage(t *testing.T) {
	env := newTestEnv(1)
	seedFile(env, walSegmentName(1), encodeTestRecord(t, 1, 0, putOp("a", "1")))
	env.appendVisible(walSegmentName(1), []byte("torn"))
	env.syncAll()

	n := bootTestNode(t, env, NewFactory(Config{}))
	sendTestRequest(t, n, 2, writeReq(2, 0, putOp("b", "2")))
	env.completeAll(t, n)

	v := n.View()
	for _, p := range []Phase{
		PhaseRecoverList,
		PhaseRecoverWAL,
		PhaseRecoverRewrite,
		PhaseWALAppend,
		PhaseWALSync,
	} {
		if v.PhaseCounts[p] == 0 {
			t.Errorf("phase %s was never entered: %v", p, v.PhaseCounts)
		}
	}
	if v.PhaseCounts[PhaseFlushWrite] != 0 || v.PhaseCounts[PhaseCompactWrite] != 0 {
		t.Errorf("below-threshold run entered a flush/compaction phase: %v", v.PhaseCounts)
	}
}

func TestViewCopiesState(t *testing.T) {
	env := newTestEnv(1)
	n := bootTestNode(t, env, NewFactory(Config{}))
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	env.completeAll(t, n)
	v := n.View()
	v.KV["a"] = Entry{Value: []byte("mutated"), Seq: 99}
	v.WAL[0].Size = 999
	again := n.View()
	if got := string(again.KV["a"].Value); got != "1" {
		t.Fatalf("mutating View.KV changed node state: %q", got)
	}
	if again.WAL[0].Size == 999 {
		t.Fatalf("mutating View.WAL changed node state")
	}
}

func TestSnapshotDeterministicAndSorted(t *testing.T) {
	build := func(ops ...Op) *Node {
		env := newTestEnv(1)
		n := bootTestNode(t, env, NewFactory(Config{}))
		sendTestRequest(t, n, 2, writeReq(1, 0, ops...))
		env.completeAll(t, n)
		return n
	}
	a := build(putOp("b", "2"), putOp("a", "1"))
	b := build(putOp("a", "1"), putOp("b", "2"))
	if !bytes.Equal(a.Snapshot(), b.Snapshot()) {
		t.Fatalf("snapshots differ for equivalent states")
	}
	if !bytes.Equal(a.Snapshot(), a.Snapshot()) {
		t.Fatalf("snapshot is not stable across calls")
	}
}
