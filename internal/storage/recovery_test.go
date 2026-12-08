package storage

import (
	"bytes"
	"strings"
	"testing"
)

func encodeTestRecord(t *testing.T, seq, applied uint64, ops ...Op) []byte {
	t.Helper()
	frame, err := encodeWALRecord(seq, Batch{AppliedIndex: applied, Ops: ops}, testLimits())
	if err != nil {
		t.Fatalf("encodeWALRecord: %v", err)
	}
	return frame
}

func seedFile(env *testEnv, name string, frames ...[]byte) {
	var data []byte
	for _, frame := range frames {
		data = append(data, frame...)
	}
	env.visible[name] = data
}

func TestRecoveryFromEmptyDisk(t *testing.T) {
	env := newTestEnv(1)
	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if v.Recovering || v.Phase != PhaseIdle || len(v.KV) != 0 {
		t.Fatalf("view = %+v, want idle empty state", v)
	}
	if v.NextWALID != 1 || v.NextBatchSeq != 1 {
		t.Fatalf("next WAL/batch = %d/%d, want 1/1", v.NextWALID, v.NextBatchSeq)
	}
}

func TestRecoveryReplaysSegmentsInOrder(t *testing.T) {
	env := newTestEnv(1)
	seedFile(env, walSegmentName(1),
		encodeTestRecord(t, 1, 0, putOp("a", "1")),
		encodeTestRecord(t, 2, 0, putOp("b", "2")))
	seedFile(env, walSegmentName(2),
		encodeTestRecord(t, 3, 0, deleteOp("a")),
		encodeTestRecord(t, 4, 0, putOp("c", "3")))
	env.syncAll()

	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if _, ok := v.KV["a"]; ok {
		t.Fatalf("deleted key a survived replay")
	}
	if string(v.KV["b"].Value) != "2" || string(v.KV["c"].Value) != "3" {
		t.Fatalf("recovered KV = %v, want b=2 and c=3", v.KV)
	}
	if v.LastDurableSeq != 4 || v.LastAppliedSeq != 4 || v.NextBatchSeq != 5 {
		t.Fatalf("sequences = durable %d applied %d next %d, want 4/4/5",
			v.LastDurableSeq, v.LastAppliedSeq, v.NextBatchSeq)
	}
	if len(v.WAL) != 2 || v.WAL[0].ID != 1 || v.WAL[1].ID != 2 {
		t.Fatalf("WAL view = %+v, want segments 1,2", v.WAL)
	}
	if v.NextWALID != 3 {
		t.Fatalf("next WAL ID = %d, want 3", v.NextWALID)
	}
}

func TestRecoveryWritesStartInFreshSegment(t *testing.T) {
	env := newTestEnv(1)
	seedFile(env, walSegmentName(7), encodeTestRecord(t, 1, 0, putOp("a", "1")))
	env.syncAll()

	n := bootTestNode(t, env, NewFactory(Config{}))
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("b", "2")))
	env.completeAll(t, n)
	v := n.View()
	if v.NextWALID != 9 {
		t.Fatalf("next WAL ID = %d, want 9", v.NextWALID)
	}
	if len(v.WAL) != 2 || v.WAL[1].ID != 8 {
		t.Fatalf("WAL view = %+v, want a new segment 8", v.WAL)
	}
	if _, ok := env.durable[walSegmentName(8)]; !ok {
		t.Fatalf("new write did not create %s", walSegmentName(8))
	}
}

func TestWALRotation(t *testing.T) {
	env := newTestEnv(1)
	factory := NewFactory(Config{WALSegmentBytes: 64})
	n := bootTestNode(t, env, factory)

	for i, key := range []string{"a", "b", "c"} {
		sendTestRequest(t, n, 2, writeReq(uint64(i+1), 0, putOp(key, "1")))
		env.completeAll(t, n)
	}
	v := n.View()
	if len(v.WAL) != 3 {
		t.Fatalf("WAL segments = %d, want 3", len(v.WAL))
	}
	for i, w := range v.WAL {
		if w.ID != uint64(i+1) {
			t.Fatalf("WAL[%d].ID = %d, want %d", i, w.ID, i+1)
		}
	}
	if v.NextWALID != 4 {
		t.Fatalf("next WAL ID = %d, want 4", v.NextWALID)
	}

	env.crash()
	n = bootTestNode(t, env, factory)
	v = n.View()
	if len(v.KV) != 3 {
		t.Fatalf("recovered KV = %v, want three keys", v.KV)
	}
	if v.NextWALID != 4 || v.NextBatchSeq != 4 {
		t.Fatalf("recovered next WAL/batch = %d/%d, want 4/4", v.NextWALID, v.NextBatchSeq)
	}

	sendTestRequest(t, n, 2, writeReq(4, 0, putOp("d", "4")))
	env.completeAll(t, n)
	v = n.View()
	if v.WAL[len(v.WAL)-1].ID != 4 {
		t.Fatalf("post-recovery write used segment %d, want 4", v.WAL[len(v.WAL)-1].ID)
	}
}

func TestWALTruncateRewritesValidPrefix(t *testing.T) {
	env := newTestEnv(1)
	factory := NewFactory(Config{})
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	env.completeAll(t, n)
	valid := env.file(walSegmentName(1), true)
	if len(valid) == 0 {
		t.Fatalf("valid WAL prefix is empty")
	}

	env.appendVisible(walSegmentName(1), []byte("torn-tail"))
	env.syncAll()
	env.crash()

	n = bootTestNode(t, env, factory)
	v := n.View()
	if v.WALTruncations != 1 {
		t.Fatalf("WAL truncations = %d, want 1", v.WALTruncations)
	}
	if !strings.Contains(v.LastRecoveryNote, "truncated "+walSegmentName(1)) {
		t.Fatalf("recovery note = %q", v.LastRecoveryNote)
	}
	if len(v.WAL) != 1 {
		t.Fatalf("WAL view = %+v, want one segment", v.WAL)
	}
	w := v.WAL[0]
	if !w.Truncated || w.Size != uint64(len(valid)) || w.ValidEnd != uint64(len(valid)) {
		t.Fatalf("WAL info = %+v, want truncated at %d", w, len(valid))
	}
	if !bytes.Equal(env.file(walSegmentName(1), true), valid) {
		t.Fatalf("durable WAL was not rewritten to the valid prefix")
	}
	if got := string(v.KV["a"].Value); got != "1" {
		t.Fatalf("KV[a] = %q after truncation, want 1", got)
	}

	sendTestRequest(t, n, 2, writeReq(2, 0, putOp("b", "2")))
	env.completeAll(t, n)
	env.crash()
	n = bootTestNode(t, env, factory)
	v = n.View()
	if len(v.KV) != 2 {
		t.Fatalf("KV after post-truncation write = %v, want two keys", v.KV)
	}
	if v.WALTruncations != 0 {
		t.Fatalf("truncations after clean restart = %d, want 0", v.WALTruncations)
	}
}

func TestNonFinalWALCorruptionFailsRecovery(t *testing.T) {
	env := newTestEnv(1)
	seedFile(env, walSegmentName(1), encodeTestRecord(t, 1, 0, putOp("a", "1")))
	env.visible[walSegmentName(2)] = []byte("garbage")
	seedFile(env, walSegmentName(3), encodeTestRecord(t, 3, 0, putOp("c", "3")))
	env.syncAll()

	factory := NewFactory(Config{})
	msg := mustPanic(t, "non-final WAL corruption", func() {
		bootTestNode(t, env, factory)
	})
	if !strings.Contains(msg, "not the final segment") {
		t.Fatalf("panic = %q, want a non-final segment diagnostic", msg)
	}
}

func TestFinalWALHardCorruptionFailsRecovery(t *testing.T) {
	env := newTestEnv(1)
	dup := encodeTestRecord(t, 1, 0, putOp("a", "1"))
	seedFile(env, walSegmentName(1), dup, dup)
	env.syncAll()

	msg := mustPanic(t, "duplicate batch sequence", func() {
		bootTestNode(t, env, NewFactory(Config{}))
	})
	if !strings.Contains(msg, "batch sequence") {
		t.Fatalf("panic = %q, want a batch sequence diagnostic", msg)
	}
}

func TestWALTruncateEmptyPrefix(t *testing.T) {
	env := newTestEnv(1)
	env.visible[walSegmentName(1)] = []byte("garbage that is not a record")
	env.syncAll()

	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if v.WALTruncations != 1 {
		t.Fatalf("truncations = %d, want 1", v.WALTruncations)
	}
	if len(v.WAL) != 1 {
		t.Fatalf("WAL view = %+v, want one segment", v.WAL)
	}
	if w := v.WAL[0]; !w.Truncated || w.Size != 0 || w.ValidEnd != 0 {
		t.Fatalf("WAL info = %+v, want zero-length valid prefix", w)
	}
	if got := env.file(walSegmentName(1), true); len(got) != 0 {
		t.Fatalf("durable WAL = %d bytes, want zero", len(got))
	}
	if len(v.KV) != 0 {
		t.Fatalf("KV = %v, want empty", v.KV)
	}

	env.crash()
	n = bootTestNode(t, env, NewFactory(Config{}))
	if got := n.View().WALTruncations; got != 0 {
		t.Fatalf("truncations after restart = %d, want 0", got)
	}
}

func TestRecoveryCrashDuringTruncation(t *testing.T) {
	valid := encodeTestRecord(t, 1, 0, putOp("a", "1"))
	for _, crashAt := range []string{"replace", "sync"} {
		t.Run(crashAt, func(t *testing.T) {
			env := newTestEnv(1)
			seedFile(env, walSegmentName(1), valid)
			env.appendVisible(walSegmentName(1), []byte("corrupt-tail"))
			env.syncAll()

			factory := NewFactory(Config{})
			node := factory(env)
			n := node.(*Node)
			n.Start()
			env.completeNext(t, n) // List -> Read
			env.completeNext(t, n) // Read -> Replace
			if n.View().Phase != PhaseRecoverRewrite {
				t.Fatalf("phase = %s, want %s", n.View().Phase, PhaseRecoverRewrite)
			}
			if crashAt == "sync" {
				env.completeNext(t, n) // Replace -> Sync
			}
			env.crash() // rewrite is not durable; the torn tail returns

			n = bootTestNode(t, env, factory)
			v := n.View()
			if v.WALTruncations != 1 {
				t.Fatalf("truncations = %d, want 1", v.WALTruncations)
			}
			if !bytes.Equal(env.file(walSegmentName(1), true), valid) {
				t.Fatalf("WAL prefix was not rewritten after the recovery crash")
			}
			if string(v.KV["a"].Value) != "1" {
				t.Fatalf("KV[a] = %q, want 1", v.KV["a"].Value)
			}
		})
	}
}

func TestRecoveryUnknownFiles(t *testing.T) {
	env := newTestEnv(1)
	seedFile(env, walSegmentName(1), encodeTestRecord(t, 1, 0, putOp("a", "1")))
	env.visible["notes.txt"] = []byte("scratch")
	env.visible["scratch.bin"] = []byte("not a segment")
	env.syncAll()

	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if len(v.UnknownFiles) != 2 || v.UnknownFiles[0] != "notes.txt" || v.UnknownFiles[1] != "scratch.bin" {
		t.Fatalf("unknown files = %v, want sorted notes.txt, scratch.bin", v.UnknownFiles)
	}
}

func TestRecoveryMalformedNamesFail(t *testing.T) {
	cases := []struct {
		name string
		file string
	}{
		{"malformed WAL", "wal-1.log"},
		{"zero WAL", "wal-000000.log"},
		{"WAL prefix without suffix", "wal-notes"},
		{"WAL with extra suffix", "wal-000001.log.bak"},
		{"malformed SSTable", "sst-1.sst"},
		{"zero SSTable", "sst-000000.sst"},
		{"SSTable without manifest", "sst-000001.sst"},
		{"short manifest", "MANIFEST"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newTestEnv(1)
			env.visible[tc.file] = []byte("x")
			env.syncAll()
			mustPanic(t, tc.name, func() {
				bootTestNode(t, env, NewFactory(Config{}))
			})
		})
	}
}

func TestRecoveryIsIdempotent(t *testing.T) {
	env := newTestEnv(1)
	seedFile(env, walSegmentName(1),
		encodeTestRecord(t, 1, 5, putOp("a", "1"), putOp("b", "2")),
		encodeTestRecord(t, 2, 0, deleteOp("a")))
	env.syncAll()

	factory := NewFactory(Config{})
	first := bootTestNode(t, env, factory)
	second := bootTestNode(t, env, factory)
	fv, sv := first.View(), second.View()
	if len(fv.KV) != len(sv.KV) || string(sv.KV["b"].Value) != "2" {
		t.Fatalf("replay results differ: first=%v second=%v", fv.KV, sv.KV)
	}
	if fv.LastDurableSeq != sv.LastDurableSeq || fv.AppliedIndex != sv.AppliedIndex ||
		fv.NextBatchSeq != sv.NextBatchSeq {
		t.Fatalf("replay counters differ: first=%+v second=%+v", fv, sv)
	}
	if _, ok := sv.KV["a"]; ok {
		t.Fatalf("deleted key a reappeared on the second replay")
	}
}

func TestParseListStrict(t *testing.T) {
	ok, err := parseList([]byte("b\t2\na\t1\n"))
	if err != nil || len(ok) != 2 || ok[0].name != "b" || ok[0].size != 2 {
		t.Fatalf("parseList(valid) = %+v, %v", ok, err)
	}
	if files, err := parseList(nil); err != nil || len(files) != 0 {
		t.Fatalf("parseList(empty) = %+v, %v", files, err)
	}
	bad := []string{
		"a\t1",
		"a\t1\n\n",
		"a1\n",
		"a\t-1\n",
		"a\tx\n",
		"a\t1\na\t2\n",
		"a\t1\t2\n",
		"\t1\n",
	}
	for _, data := range bad {
		if _, err := parseList([]byte(data)); err == nil {
			t.Fatalf("parseList(%q) accepted malformed input", data)
		}
	}
}

func TestRecoveryBatchAtomicity(t *testing.T) {
	env := newTestEnv(1)
	seedFile(env, walSegmentName(1),
		encodeTestRecord(t, 1, 2, putOp("a", "1"), putOp("b", "2"), deleteOp("c")))
	env.syncAll()
	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if len(v.KV) != 2 || v.KV["a"].Seq != 1 || v.KV["b"].Seq != 1 {
		t.Fatalf("replayed batch = %v, want a and b at seq 1", v.KV)
	}
	if v.LastAppliedSeq != 1 || v.AppliedIndex != 2 {
		t.Fatalf("counters = seq %d applied %d, want 1/2", v.LastAppliedSeq, v.AppliedIndex)
	}
}
