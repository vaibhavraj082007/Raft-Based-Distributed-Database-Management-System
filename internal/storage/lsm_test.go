package storage

import (
	"bytes"
	"testing"
)

func TestLogicalMapMatchesGetAcrossFlushAndCompaction(t *testing.T) {
	env := newTestEnv(1)
	cfg := Config{FlushEntries: 2, FlushBytes: 1 << 20, CompactionThreshold: 3}
	n := bootTestNode(t, env, NewFactory(cfg))

	keys := []string{"a", "b", "c", "d", "e", "missing"}
	check := func(step string) {
		t.Helper()
		v := n.View()
		for i, key := range keys {
			sendTestRequest(t, n, 2, getReq(uint64(1000+i), key))
			resp := lastResponse(t, env)
			e, live := v.KV[key]
			if live {
				if !resp.Found || !bytes.Equal(resp.Value, e.Value) || resp.BatchSeq != e.Seq {
					t.Fatalf("%s: get %q = %+v, live entry %+v", step, key, resp, e)
				}
			} else if resp.Found {
				t.Fatalf("%s: get %q found %q but the live map says deleted", step, key, resp.Value)
			}
		}
	}

	batches := [][]Op{
		{putOp("a", "1"), putOp("b", "2")},
		{putOp("c", "3"), deleteOp("a")},
		{putOp("d", "4"), putOp("e", "")},
		{deleteOp("b"), putOp("c", "updated")},
		{putOp("a", "back"), deleteOp("e")},
	}
	for i, ops := range batches {
		sendTestRequest(t, n, 2, writeReq(uint64(i+1), 0, ops...))
		env.completeAll(t, n)
		check("after batch")
	}
	v := n.View()
	if v.Flushes == 0 || v.Compactions == 0 {
		t.Fatalf("test did not exercise flush and compaction: flushes=%d compactions=%d",
			v.Flushes, v.Compactions)
	}
}

func TestFlushLifecycleAcrossRestart(t *testing.T) {
	env := newTestEnv(1)
	cfg := Config{FlushEntries: 2, FlushBytes: 1 << 20, CompactionThreshold: 1000, WALSegmentBytes: 64}
	factory := NewFactory(cfg)
	n := bootTestNode(t, env, factory)

	if v := n.View(); v.ManifestGeneration != 1 || len(v.Tables) != 0 {
		t.Fatalf("fresh view = gen %d tables %d, want gen 1 tables 0", v.ManifestGeneration, len(v.Tables))
	}

	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1"), putOp("b", "2")))
	env.completeAll(t, n)
	v := n.View()
	if v.Flushes != 1 || len(v.Tables) != 1 || v.LastFlushedSeq != 1 || v.ManifestGeneration != 2 {
		t.Fatalf("after first flush: %+v", v)
	}
	if v.ActiveEntries != 0 || v.ImmutableEntries != 0 {
		t.Fatalf("after first flush active=%d immutable=%d", v.ActiveEntries, v.ImmutableEntries)
	}

	sendTestRequest(t, n, 2, writeReq(2, 0, putOp("c", "3"), putOp("d", "4")))
	env.completeAll(t, n)
	v = n.View()
	if v.Flushes != 2 || len(v.Tables) != 2 || v.LastFlushedSeq != 2 || v.ManifestGeneration != 3 {
		t.Fatalf("after second flush: %+v", v)
	}
	for i := 1; i < len(v.Tables); i++ {
		if v.Tables[i-1].ID >= v.Tables[i].ID {
			t.Fatalf("tables are not sorted: %+v", v.Tables)
		}
	}

	sendTestRequest(t, n, 2, writeReq(3, 0, putOp("e", "")))
	env.completeAll(t, n)
	v = n.View()
	if len(v.Tables) != 2 || v.ActiveEntries != 1 || v.LastFlushedSeq != 2 {
		t.Fatalf("after empty-value write: tables=%d active=%d flushed=%d",
			len(v.Tables), v.ActiveEntries, v.LastFlushedSeq)
	}
	if len(v.WAL) < 3 {
		t.Fatalf("WAL segments = %d, want at least 3 rotations", len(v.WAL))
	}

	want := map[string]string{"a": "1", "b": "2", "c": "3", "d": "4", "e": ""}
	for key, value := range want {
		sendTestRequest(t, n, 2, getReq(100, key))
		resp := lastResponse(t, env)
		if !resp.Found || !bytes.Equal(resp.Value, []byte(value)) {
			t.Fatalf("get %q = found=%v value=%q, want %q", key, resp.Found, resp.Value, value)
		}
	}

	// Restart: the manifest and tables are authoritative, and only the WAL
	// record above lastFlushedSeq is replayed.
	n = bootTestNode(t, env, factory)
	v = n.View()
	if v.ManifestGeneration != 3 || len(v.Tables) != 2 || v.LastFlushedSeq != 2 {
		t.Fatalf("after restart: gen=%d tables=%d flushed=%d",
			v.ManifestGeneration, len(v.Tables), v.LastFlushedSeq)
	}
	if v.ActiveEntries != 1 || v.NextBatchSeq != 4 || len(v.KV) != 5 {
		t.Fatalf("after restart: active=%d nextSeq=%d kv=%v", v.ActiveEntries, v.NextBatchSeq, v.KV)
	}
	if e, ok := v.KV["e"]; !ok || e.Value == nil || len(e.Value) != 0 {
		t.Fatalf("empty value did not survive recovery: %v", v.KV["e"])
	}

	sendTestRequest(t, n, 2, writeReq(4, 0, deleteOp("a")))
	env.completeAll(t, n)
	v = n.View()
	if v.Flushes != 1 || len(v.Tables) != 3 || v.LastFlushedSeq != 4 {
		t.Fatalf("after delete flush: flushes=%d tables=%d flushed=%d",
			v.Flushes, len(v.Tables), v.LastFlushedSeq)
	}
	sendTestRequest(t, n, 2, getReq(101, "a"))
	if resp := lastResponse(t, env); resp.Found {
		t.Fatalf("deleted key a was found")
	}
}

func TestTombstoneAndEmptyValueAcrossCompaction(t *testing.T) {
	env := newTestEnv(1)
	cfg := Config{FlushEntries: 2, FlushBytes: 1 << 20, CompactionThreshold: 2}
	n := bootTestNode(t, env, NewFactory(cfg))

	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "old"), putOp("e", "")))
	env.completeAll(t, n)
	if v := n.View(); len(v.Tables) != 1 || v.Compactions != 0 {
		t.Fatalf("after first flush: tables=%d compactions=%d", len(v.Tables), v.Compactions)
	}

	sendTestRequest(t, n, 2, writeReq(2, 0, deleteOp("a")))
	env.completeAll(t, n)
	sendTestRequest(t, n, 2, writeReq(3, 0, putOp("b", "2")))
	env.completeAll(t, n)

	v := n.View()
	if len(v.Tables) != 1 || v.Compactions != 1 {
		t.Fatalf("after compaction: tables=%d compactions=%d", len(v.Tables), v.Compactions)
	}
	if v.TombstoneCount != 0 {
		t.Fatalf("full compaction left %d tombstones", v.TombstoneCount)
	}
	if len(n.tables) != 1 {
		t.Fatalf("cached tables = %d, want 1", len(n.tables))
	}
	foundEmpty := false
	for _, e := range n.tables[0].entries {
		if string(e.key) == "a" {
			t.Fatalf("deleted key a survived full compaction: %+v", e)
		}
		if string(e.key) == "e" {
			foundEmpty = true
			if e.value == nil || len(e.value) != 0 {
				t.Fatalf("empty value became %v", e.value)
			}
		}
	}
	if !foundEmpty {
		t.Fatalf("empty-value key e is missing from the compacted table")
	}

	sendTestRequest(t, n, 2, getReq(10, "a"))
	if resp := lastResponse(t, env); resp.Found {
		t.Fatalf("get a found a deleted key")
	}
	sendTestRequest(t, n, 2, getReq(11, "e"))
	if resp := lastResponse(t, env); !resp.Found || resp.Value == nil || len(resp.Value) != 0 {
		t.Fatalf("get e = %+v, want a live empty value", resp)
	}
	sendTestRequest(t, n, 2, getReq(12, "b"))
	if resp := lastResponse(t, env); !resp.Found || string(resp.Value) != "2" {
		t.Fatalf("get b = %+v, want 2", resp)
	}

	// Delete the empty value, flush and compact again. The tombstone must keep
	// shadowing the table that held the empty value.
	sendTestRequest(t, n, 2, writeReq(4, 0, deleteOp("e")))
	env.completeAll(t, n)
	sendTestRequest(t, n, 2, writeReq(5, 0, putOp("c", "3")))
	env.completeAll(t, n)
	v = n.View()
	if len(v.Tables) != 1 || v.Compactions != 2 {
		t.Fatalf("after second compaction: tables=%d compactions=%d", len(v.Tables), v.Compactions)
	}
	sendTestRequest(t, n, 2, getReq(13, "e"))
	if resp := lastResponse(t, env); resp.Found {
		t.Fatalf("deleted empty-value key e was resurrected")
	}
	for key, value := range map[string]string{"b": "2", "c": "3"} {
		sendTestRequest(t, n, 2, getReq(14, key))
		if resp := lastResponse(t, env); !resp.Found || string(resp.Value) != value {
			t.Fatalf("get %s = %+v, want %s", key, resp, value)
		}
	}
}

func TestReadsDuringFlushPipeline(t *testing.T) {
	env := newTestEnv(1)
	cfg := Config{FlushEntries: 1, FlushBytes: 1 << 20, CompactionThreshold: 1000}
	n := bootTestNode(t, env, NewFactory(cfg))

	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	env.completeAll(t, n)

	sendTestRequest(t, n, 2, writeReq(2, 0, putOp("b", "2")))
	env.completeUntilPhase(t, n, PhaseFlushWrite)
	v := n.View()
	if !v.Busy || v.ImmutableEntries != 1 || v.ActiveEntries != 0 {
		t.Fatalf("mid-flush view = %+v", v)
	}
	sendTestRequest(t, n, 2, getReq(10, "a"))
	if resp := lastResponse(t, env); !resp.Found || string(resp.Value) != "1" {
		t.Fatalf("get a mid-flush = %+v", resp)
	}
	sendTestRequest(t, n, 2, getReq(11, "b"))
	if resp := lastResponse(t, env); !resp.Found || string(resp.Value) != "2" {
		t.Fatalf("get b mid-flush = %+v", resp)
	}

	env.completeAll(t, n)
	v = n.View()
	if v.Busy || len(v.Tables) != 2 || v.ImmutableEntries != 0 {
		t.Fatalf("after flush: busy=%v tables=%d immutable=%d", v.Busy, len(v.Tables), v.ImmutableEntries)
	}
	sendTestRequest(t, n, 2, getReq(12, "b"))
	if resp := lastResponse(t, env); !resp.Found || string(resp.Value) != "2" {
		t.Fatalf("get b after flush = %+v", resp)
	}
}

func TestFlushThresholdByBytes(t *testing.T) {
	env := newTestEnv(1)
	cfg := Config{FlushBytes: 40, FlushEntries: 1000}
	n := bootTestNode(t, env, NewFactory(cfg))
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "0123456789")))
	env.completeAll(t, n)
	v := n.View()
	if v.Flushes != 1 || len(v.Tables) != 1 || v.ActiveEntries != 0 {
		t.Fatalf("byte threshold did not flush: %+v", v)
	}
}

func TestAppliedIndexPersistsThroughFlush(t *testing.T) {
	env := newTestEnv(1)
	cfg := Config{FlushEntries: 1, CompactionThreshold: 1000}
	factory := NewFactory(cfg)
	n := bootTestNode(t, env, factory)

	sendTestRequest(t, n, 2, writeReq(1, 5, putOp("a", "1")))
	env.completeAll(t, n)
	sendTestRequest(t, n, 2, writeReq(2, 9, putOp("b", "2")))
	env.completeAll(t, n)
	if v := n.View(); v.AppliedIndex != 9 || v.ManifestGeneration != 3 {
		t.Fatalf("before restart: applied=%d gen=%d", v.AppliedIndex, v.ManifestGeneration)
	}

	n = bootTestNode(t, env, factory)
	if v := n.View(); v.AppliedIndex != 9 || v.ManifestGeneration != 3 {
		t.Fatalf("after restart: applied=%d gen=%d", v.AppliedIndex, v.ManifestGeneration)
	}
	sendTestRequest(t, n, 2, writeReq(3, 9, putOp("c", "3")))
	if resp := lastResponse(t, env); resp.Kind != ResponseError {
		t.Fatalf("stale applied index response = %+v, want error", resp)
	}
	if v := n.View(); len(v.KV) != 2 {
		t.Fatalf("rejected batch changed state: %v", v.KV)
	}
}

func TestManifestGenerationMonotonicAcrossRestarts(t *testing.T) {
	env := newTestEnv(1)
	cfg := Config{FlushEntries: 1, CompactionThreshold: 2}
	factory := NewFactory(cfg)
	n := bootTestNode(t, env, factory)

	last := n.View().ManifestGeneration
	for i := 1; i <= 6; i++ {
		sendTestRequest(t, n, 2, writeReq(uint64(i), 0, putOp("k", string(rune('a'+i)))))
		env.completeAll(t, n)
		v := n.View()
		if v.ManifestGeneration < last {
			t.Fatalf("generation regressed: %d -> %d", last, v.ManifestGeneration)
		}
		if i >= 2 && v.ManifestGeneration <= last {
			t.Fatalf("generation did not advance after flush/compaction: %d", v.ManifestGeneration)
		}
		last = v.ManifestGeneration
	}
	if v := n.View(); v.Compactions == 0 {
		t.Fatalf("threshold 2 never compacted")
	}

	n = bootTestNode(t, env, factory)
	if v := n.View(); v.ManifestGeneration != last {
		t.Fatalf("generation after restart = %d, want %d", v.ManifestGeneration, last)
	}
}

func TestCompactionOfOnlyTombstonesLeavesNoTables(t *testing.T) {
	env := newTestEnv(1)
	cfg := Config{FlushEntries: 1, FlushBytes: 1 << 20, CompactionThreshold: 2}
	factory := NewFactory(cfg)
	n := bootTestNode(t, env, factory)

	sendTestRequest(t, n, 2, writeReq(1, 0, deleteOp("a")))
	env.completeAll(t, n)
	sendTestRequest(t, n, 2, writeReq(2, 0, deleteOp("b")))
	env.completeAll(t, n)

	v := n.View()
	if len(v.Tables) != 0 || v.Compactions != 1 || v.TombstoneCount != 0 {
		t.Fatalf("all-tombstone compaction left tables=%d compactions=%d tombstones=%d",
			len(v.Tables), v.Compactions, v.TombstoneCount)
	}
	if v.ManifestGeneration != 4 {
		t.Fatalf("manifest generation = %d, want 4", v.ManifestGeneration)
	}

	n = bootTestNode(t, env, factory)
	v = n.View()
	if len(v.Tables) != 0 || len(v.KV) != 0 || v.ManifestGeneration != 4 {
		t.Fatalf("restart after empty compaction: tables=%d kv=%v gen=%d",
			len(v.Tables), v.KV, v.ManifestGeneration)
	}
}

func TestMergeTablesKeepsPartialTombstones(t *testing.T) {
	t1 := &tableState{info: TableInfo{ID: 1}, entries: []memEntry{
		{key: []byte("a"), value: []byte("old"), seq: 1},
		{key: []byte("b"), value: []byte("2"), seq: 1},
		{key: []byte("e"), value: make([]byte, 0), seq: 1},
	}}
	t2 := &tableState{info: TableInfo{ID: 2}, entries: []memEntry{
		{key: []byte("a"), value: nil, seq: 2},
		{key: []byte("c"), value: []byte("3"), seq: 2},
	}}
	t3 := &tableState{info: TableInfo{ID: 3}, entries: []memEntry{
		{key: []byte("a"), value: []byte("new"), seq: 3},
	}}

	partial := mergeTables([]*tableState{t1, t2}, false)
	if len(partial) != 4 {
		t.Fatalf("partial merge = %+v, want 4 keys", partial)
	}
	if e := findMemEntry(partial, "a"); e == nil || e.value != nil || e.seq != 2 {
		t.Fatalf("partial merge tombstone = %+v, want tombstone seq 2", e)
	}
	full := mergeTables([]*tableState{t1, t2}, true)
	if findMemEntry(full, "a") != nil {
		t.Fatalf("full merge kept the shadowed tombstone: %+v", full)
	}
	if e := findMemEntry(full, "e"); e == nil || e.value == nil || len(e.value) != 0 {
		t.Fatalf("full merge lost the empty value: %+v", e)
	}

	all := mergeTables([]*tableState{t1, t2, t3}, true)
	if e := findMemEntry(all, "a"); e == nil || string(e.value) != "new" || e.seq != 3 {
		t.Fatalf("newest put did not win: %+v", e)
	}
}

func TestMergeTablesTieBreaksByTableID(t *testing.T) {
	low := &tableState{info: TableInfo{ID: 1}, entries: []memEntry{
		{key: []byte("a"), value: []byte("low"), seq: 5},
	}}
	high := &tableState{info: TableInfo{ID: 2}, entries: []memEntry{
		{key: []byte("a"), value: []byte("high"), seq: 5},
	}}
	out := mergeTables([]*tableState{high, low}, false)
	if len(out) != 1 || string(out[0].value) != "high" {
		t.Fatalf("tie-break = %+v, want high table's value", out)
	}
}

func findMemEntry(entries []memEntry, key string) *memEntry {
	for i := range entries {
		if string(entries[i].key) == key {
			return &entries[i]
		}
	}
	return nil
}
