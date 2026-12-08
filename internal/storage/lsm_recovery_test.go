package storage

import (
	"bytes"
	"strings"
	"testing"
)

func seedTableAndManifest(t *testing.T, env *testEnv, entries []memEntry) (TableInfo, manifestState) {
	t.Helper()
	data, info, err := encodeSSTable(1, entries, defaultLimits())
	if err != nil {
		t.Fatalf("encodeSSTable: %v", err)
	}
	m := manifestState{
		Generation:     1,
		LastFlushedSeq: info.MaxSeq,
		NextSSTID:      2,
		NextWALID:      1,
		Tables:         []TableInfo{info},
	}
	mdata, err := encodeManifest(m, defaultLimits())
	if err != nil {
		t.Fatalf("encodeManifest: %v", err)
	}
	env.visible[sstName(1)] = data
	env.visible[manifestFile] = mdata
	env.syncAll()
	return info, m
}

func TestRecoveryLoadsManifestAndTables(t *testing.T) {
	env := newTestEnv(1)
	seedTableAndManifest(t, env, []memEntry{
		{key: []byte("a"), value: []byte("1"), seq: 1},
		{key: []byte("b"), value: nil, seq: 2},
		{key: []byte("e"), value: make([]byte, 0), seq: 2},
	})
	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if len(v.Tables) != 1 || v.LastFlushedSeq != 2 || v.AppliedIndex != 0 {
		t.Fatalf("recovered view = %+v", v)
	}
	if len(v.KV) != 2 || string(v.KV["a"].Value) != "1" {
		t.Fatalf("KV = %v", v.KV)
	}
	if _, ok := v.KV["b"]; ok {
		t.Fatalf("tombstone key b is live")
	}
	if e, ok := v.KV["e"]; !ok || e.Value == nil || len(e.Value) != 0 {
		t.Fatalf("empty value e = %+v", e)
	}
	if v.NextSSTID != 2 {
		t.Fatalf("next SSTable ID = %d, want 2", v.NextSSTID)
	}
}

func TestRecoveryMissingManifestWithTableFails(t *testing.T) {
	env := newTestEnv(1)
	data, _, err := encodeSSTable(1, []memEntry{{key: []byte("a"), value: []byte("1"), seq: 1}}, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	env.visible[sstName(1)] = data
	env.syncAll()
	msg := mustPanic(t, "missing manifest with table", func() {
		bootTestNode(t, env, NewFactory(Config{}))
	})
	if !strings.Contains(msg, "no manifest") {
		t.Fatalf("panic = %q, want a missing-manifest error", msg)
	}
}

func TestRecoveryCorruptManifestFails(t *testing.T) {
	env := newTestEnv(1)
	data, err := encodeManifest(manifestState{Generation: 1, NextSSTID: 1, NextWALID: 1}, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	env.visible[manifestFile] = data
	env.syncAll()
	msg := mustPanic(t, "corrupt manifest", func() {
		bootTestNode(t, env, NewFactory(Config{}))
	})
	if !strings.Contains(msg, "manifest") {
		t.Fatalf("panic = %q, want a manifest error", msg)
	}
}

func TestRecoveryCorruptLiveTableFails(t *testing.T) {
	env := newTestEnv(1)
	seedTableAndManifest(t, env, []memEntry{{key: []byte("a"), value: []byte("1"), seq: 1}})
	env.visible[sstName(1)][9] ^= 0xff
	env.syncAll()
	msg := mustPanic(t, "corrupt live table", func() {
		bootTestNode(t, env, NewFactory(Config{}))
	})
	if !strings.Contains(msg, "loading table") {
		t.Fatalf("panic = %q, want a table error", msg)
	}
}

func TestRecoveryManifestMetadataMismatchFails(t *testing.T) {
	env := newTestEnv(1)
	info, m := seedTableAndManifest(t, env, []memEntry{{key: []byte("a"), value: []byte("1"), seq: 1}})
	m.Tables[0].ContentHash = info.ContentHash + 1
	data, err := encodeManifest(m, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	env.visible[manifestFile] = data
	env.syncAll()
	msg := mustPanic(t, "manifest metadata mismatch", func() {
		bootTestNode(t, env, NewFactory(Config{}))
	})
	if !strings.Contains(msg, "metadata does not match") {
		t.Fatalf("panic = %q, want a metadata mismatch", msg)
	}
}

func TestRecoveryManifestSizeMismatchFails(t *testing.T) {
	env := newTestEnv(1)
	info, m := seedTableAndManifest(t, env, []memEntry{{key: []byte("a"), value: []byte("1"), seq: 1}})
	m.Tables[0].FileSize = info.FileSize + 1
	data, err := encodeManifest(m, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	env.visible[manifestFile] = data
	env.syncAll()
	msg := mustPanic(t, "manifest size mismatch", func() {
		bootTestNode(t, env, NewFactory(Config{}))
	})
	if !strings.Contains(msg, "manifest says") {
		t.Fatalf("panic = %q, want a size mismatch", msg)
	}
}

func TestRecoveryManifestMissingTableFails(t *testing.T) {
	env := newTestEnv(1)
	info, m := seedTableAndManifest(t, env, []memEntry{{key: []byte("a"), value: []byte("1"), seq: 1}})
	missing := cloneTableInfo(info)
	missing.ID = 2
	m.Tables = []TableInfo{missing}
	m.NextSSTID = 3
	data, err := encodeManifest(m, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	env.visible[manifestFile] = data
	env.syncAll()
	msg := mustPanic(t, "manifest missing table", func() {
		bootTestNode(t, env, NewFactory(Config{}))
	})
	if !strings.Contains(msg, "missing table") {
		t.Fatalf("panic = %q, want a missing-table error", msg)
	}
}

func TestRecoveryIgnoresOrphanTables(t *testing.T) {
	env := newTestEnv(1)
	m := manifestState{Generation: 1, NextSSTID: 1, NextWALID: 1}
	mdata, err := encodeManifest(m, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	orphan, _, err := encodeSSTable(3, []memEntry{{key: []byte("z"), value: []byte("9"), seq: 1}}, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	env.visible[manifestFile] = mdata
	env.visible[sstName(3)] = orphan
	env.visible["sst-000004.sst"] = []byte("not a table")
	env.syncAll()

	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if len(v.Tables) != 0 || len(v.KV) != 0 {
		t.Fatalf("orphan tables leaked into state: %+v", v)
	}
	if v.NextSSTID != 5 {
		t.Fatalf("next SSTable ID = %d, want 5 after orphan reconciliation", v.NextSSTID)
	}
}

func TestRecoveryReplaysOnlyAboveWatermark(t *testing.T) {
	env := newTestEnv(1)
	m := manifestState{Generation: 1, LastFlushedSeq: 5, NextSSTID: 1, NextWALID: 2}
	mdata, err := encodeManifest(m, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	env.visible[manifestFile] = mdata
	seedFile(env, walSegmentName(1),
		encodeTestRecord(t, 4, 0, putOp("a", "old")),
		encodeTestRecord(t, 6, 0, putOp("a", "new")),
	)
	env.syncAll()

	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if v.LastFlushedSeq != 5 || v.LastAppliedSeq != 6 || v.NextBatchSeq != 7 {
		t.Fatalf("watermark counters = flushed %d applied %d next %d",
			v.LastFlushedSeq, v.LastAppliedSeq, v.NextBatchSeq)
	}
	if string(v.KV["a"].Value) != "new" {
		t.Fatalf("KV[a] = %q, want new", v.KV["a"].Value)
	}
	if v.ActiveEntries != 1 {
		t.Fatalf("active entries = %d, want only the replayed record", v.ActiveEntries)
	}
}

func TestRecoveryInitialManifestPersistsAppliedIndex(t *testing.T) {
	env := newTestEnv(1)
	seedFile(env, walSegmentName(1), encodeTestRecord(t, 1, 7, putOp("a", "1")))
	env.syncAll()

	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if v.ManifestGeneration != 1 || v.AppliedIndex != 7 {
		t.Fatalf("view gen=%d applied=%d", v.ManifestGeneration, v.AppliedIndex)
	}
	data := env.file(manifestFile, true)
	m, err := decodeManifest(data, defaultLimits())
	if err != nil {
		t.Fatalf("decode persisted initial manifest: %v", err)
	}
	if m.Generation != 1 || m.LastFlushedSeq != 0 || m.AppliedIndex != 7 || len(m.Tables) != 0 {
		t.Fatalf("initial manifest = %+v", m)
	}
	if m.NextWALID != 2 {
		t.Fatalf("initial manifest nextWALID = %d, want 2", m.NextWALID)
	}
}

func TestSSTableCorruptionFailsRecoveryWithClearError(t *testing.T) {
	env := newTestEnv(1)
	seedTableAndManifest(t, env, []memEntry{
		{key: []byte("a"), value: []byte("1"), seq: 1},
		{key: []byte("b"), value: []byte("2"), seq: 1},
	})
	data := env.visible[sstName(1)]
	headerLen := tableHeaderLenForTest(t, data)
	data[headerLen+8] ^= 0xff
	env.syncAll()
	msg := mustPanic(t, "sstable corruption", func() {
		bootTestNode(t, env, NewFactory(Config{}))
	})
	if !strings.Contains(msg, "crc32") {
		t.Fatalf("panic = %q, want a checksum error", msg)
	}
}

func TestRecoveryTombstoneShadowsLoadedTable(t *testing.T) {
	env := newTestEnv(1)
	seedTableAndManifest(t, env, []memEntry{
		{key: []byte("a"), value: []byte("1"), seq: 1},
	})
	seedFile(env, walSegmentName(1),
		encodeTestRecord(t, 2, 0, deleteOp("a")),
	)
	env.syncAll()
	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if _, ok := v.KV["a"]; ok {
		t.Fatalf("tombstone in WAL did not shadow the table value")
	}
	if v.ActiveEntries != 1 || v.TombstoneCount != 1 {
		t.Fatalf("active=%d tombstones=%d, want one tombstone", v.ActiveEntries, v.TombstoneCount)
	}
}

func TestManifestFileZeroLengthWithNoTablesIsFresh(t *testing.T) {
	env := newTestEnv(1)
	env.visible[manifestFile] = nil
	env.syncAll()
	n := bootTestNode(t, env, NewFactory(Config{}))
	v := n.View()
	if v.ManifestGeneration != 1 || len(v.Tables) != 0 {
		t.Fatalf("view = %+v, want a fresh generation-1 manifest", v)
	}
	if !bytes.Contains(env.file(manifestFile, true), []byte(manifestMagic)) {
		t.Fatalf("initial manifest was not written")
	}
}
