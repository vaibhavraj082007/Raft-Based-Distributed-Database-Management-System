package storage

import (
	"bytes"
	"strings"
	"testing"

	"raftkv/internal/sim"
)

func flushTestConfig() Config {
	return Config{FlushEntries: 1, FlushBytes: 1 << 20, CompactionThreshold: 1000}
}

func compactionTestConfig() Config {
	return Config{FlushEntries: 1, FlushBytes: 1 << 20, CompactionThreshold: 2}
}

func assertAckedKeys(t *testing.T, s *sim.Sim, want map[string]string) {
	t.Helper()
	v, up := storageView(t, s)
	if !up {
		t.Fatalf("storage node is down")
	}
	if v.Recovering {
		t.Fatalf("storage node is still recovering")
	}
	if len(v.KV) != len(want) {
		t.Fatalf("KV = %v, want %d keys", v.KV, len(want))
	}
	for k, value := range want {
		e, ok := v.KV[k]
		if !ok || !bytes.Equal(e.Value, []byte(value)) {
			t.Fatalf("KV[%s] = %+v (present=%v), want %q", k, e, ok, value)
		}
	}
}

func TestSimFlushCrashPoints(t *testing.T) {
	cases := []struct {
		name   string
		phase  Phase
		orphan bool
	}{
		// At flush-write the SSTable Replace has not completed, so no file
		// exists. At every later boundary the table exists on disk but the old
		// manifest does not reference it.
		{"write", PhaseFlushWrite, false},
		{"sync", PhaseFlushSync, true},
		{"manifest-write", PhaseFlushManifestWrite, true},
		{"manifest-sync", PhaseFlushManifestSync, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, h := newStorageSim(t, flushTestConfig(), []Request{writeReq(1, 0, putOp("a", "1"))})
			runToStoragePhase(t, s, tc.phase)
			crashAndRestartStorage(t, s)
			if err := s.RunUntilIdle(); err != nil {
				t.Fatalf("RunUntilIdle: %v", err)
			}
			assertAckedKeys(t, s, map[string]string{"a": "1"})
			if got := h.responseCount(); got != 1 {
				t.Fatalf("responses = %d, want 1", got)
			}
			v, _ := storageView(t, s)
			if v.LastFlushedSeq != 1 || len(v.Tables) != 1 {
				t.Fatalf("recovery did not re-flush the replayed memtable: flushed=%d tables=%d",
					v.LastFlushedSeq, len(v.Tables))
			}
			wantID := uint64(1)
			if tc.orphan {
				wantID = 2
				if !strings.Contains(v.LastRecoveryNote, "orphan") {
					t.Fatalf("recovery note = %q, want an orphan note", v.LastRecoveryNote)
				}
			} else if v.LastRecoveryNote != "" {
				t.Fatalf("recovery note = %q, want empty", v.LastRecoveryNote)
			}
			if got := v.Tables[0].ID; got != wantID {
				t.Fatalf("re-flushed table ID = %d, want %d", got, wantID)
			}
			if v.NextSSTID != wantID+1 {
				t.Fatalf("next SSTable ID = %d, want %d", v.NextSSTID, wantID+1)
			}
		})
	}
}

func TestSimCompactionCrashPoints(t *testing.T) {
	cases := []struct {
		name   string
		phase  Phase
		orphan bool
	}{
		{"write", PhaseCompactWrite, false},
		{"sync", PhaseCompactSync, true},
		{"manifest-write", PhaseCompactManifestWrite, true},
		{"manifest-sync", PhaseCompactManifestSync, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requests := []Request{
				writeReq(1, 0, putOp("a", "1")),
				writeReq(2, 0, putOp("b", "2")),
			}
			s, h := newStorageSim(t, compactionTestConfig(), requests)
			runToStoragePhase(t, s, tc.phase)
			crashAndRestartStorage(t, s)
			if err := s.RunUntilIdle(); err != nil {
				t.Fatalf("RunUntilIdle: %v", err)
			}
			assertAckedKeys(t, s, map[string]string{"a": "1", "b": "2"})
			if got := h.responseCount(); got != 2 {
				t.Fatalf("responses = %d, want 2", got)
			}
			v, _ := storageView(t, s)
			if len(v.Tables) != 2 {
				t.Fatalf("recovery should load the pre-compaction table set, got %d tables", len(v.Tables))
			}
			if v.Compactions != 0 {
				t.Fatalf("compactions after restart = %d, want 0", v.Compactions)
			}
			if tc.orphan {
				if !strings.Contains(v.LastRecoveryNote, "orphan") {
					t.Fatalf("recovery note = %q, want an orphan note", v.LastRecoveryNote)
				}
				if v.NextSSTID != 4 {
					t.Fatalf("next SSTable ID = %d, want 4", v.NextSSTID)
				}
			} else if v.NextSSTID != 3 {
				t.Fatalf("next SSTable ID = %d, want 3", v.NextSSTID)
			}
		})
	}
}

func TestSimCompactionCrashPointsWithTombstone(t *testing.T) {
	requests := []Request{
		writeReq(1, 0, putOp("a", "1"), putOp("b", "2")),
		writeReq(2, 0, deleteOp("a")),
	}
	for _, tc := range []struct {
		name  string
		phase Phase
	}{
		{"write", PhaseCompactWrite},
		{"sync", PhaseCompactSync},
		{"manifest-write", PhaseCompactManifestWrite},
		{"manifest-sync", PhaseCompactManifestSync},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, h := newStorageSim(t, compactionTestConfig(), requests)
			runToStoragePhase(t, s, tc.phase)
			crashAndRestartStorage(t, s)
			if err := s.RunUntilIdle(); err != nil {
				t.Fatalf("RunUntilIdle: %v", err)
			}
			assertAckedKeys(t, s, map[string]string{"b": "2"})
			if got := h.responseCount(); got != 2 {
				t.Fatalf("responses = %d, want 2", got)
			}
		})
	}
}

func TestSimStaleFlushIOAfterRestartIgnored(t *testing.T) {
	var trace bytes.Buffer
	s, h := newStorageSimConfigured(t, flushTestConfig(),
		[]Request{writeReq(1, 0, putOp("a", "1"))},
		func(sc *sim.Config) {
			sc.Trace = &trace
			sc.TraceLevel = sim.TraceDecisions
		})
	runToStoragePhase(t, s, PhaseFlushWrite)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	if got := h.responseCount(); got != 1 {
		t.Fatalf("responses = %d, want 1", got)
	}
	assertAckedKeys(t, s, map[string]string{"a": "1"})
	if !strings.Contains(trace.String(), "reason=stale") {
		t.Fatalf("trace does not record a dropped stale flush completion")
	}
}

func TestSimRecoveryCrashDuringManifest(t *testing.T) {
	requests := []Request{writeReq(1, 0, putOp("a", "1")), writeReq(2, 0, putOp("b", "2"))}
	s, h := newStorageSim(t, flushTestConfig(), requests)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("initial run: %v", err)
	}
	crashAndRestartStorage(t, s)
	runToStoragePhase(t, s, PhaseRecoverManifest)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	assertAckedKeys(t, s, map[string]string{"a": "1", "b": "2"})
	if got := h.responseCount(); got != 2 {
		t.Fatalf("responses = %d, want 2", got)
	}
}

func TestSimRecoveryCrashDuringTable(t *testing.T) {
	requests := []Request{writeReq(1, 0, putOp("a", "1")), writeReq(2, 0, putOp("b", "2"))}
	s, h := newStorageSim(t, flushTestConfig(), requests)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("initial run: %v", err)
	}
	crashAndRestartStorage(t, s)
	runToStoragePhase(t, s, PhaseRecoverTable)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	assertAckedKeys(t, s, map[string]string{"a": "1", "b": "2"})
	if got := h.responseCount(); got != 2 {
		t.Fatalf("responses = %d, want 2", got)
	}
}

func TestSimRecoveryCrashDuringInitialManifest(t *testing.T) {
	s, h := newStorageSim(t, Config{}, nil)
	runToStoragePhase(t, s, PhaseRecoverInitialManifestWrite)
	crashAndRestartStorage(t, s)
	runToStoragePhase(t, s, PhaseRecoverInitialManifestSync)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	v, up := storageView(t, s)
	if !up || v.Recovering || v.ManifestGeneration != 1 || len(v.Tables) != 0 {
		t.Fatalf("after recovery crashes: up=%v %+v", up, v)
	}
	if got := h.responseCount(); got != 0 {
		t.Fatalf("responses = %d, want 0", got)
	}
}

func TestSimLSMSameSeedSameState(t *testing.T) {
	requests := []Request{
		writeReq(1, 1, putOp("a", "1"), putOp("b", "2")),
		writeReq(2, 2, putOp("c", "3")),
		getReq(3, "a"),
		writeReq(4, 3, deleteOp("b")),
		writeReq(5, 4, putOp("d", "")),
		writeReq(6, 5, putOp("a", "updated")),
		getReq(7, "d"),
		writeReq(8, 6, deleteOp("c")),
	}
	run := func() (uint64, uint64, int) {
		s, h := newStorageSim(t, compactionTestConfig(), requests)
		if err := s.RunUntilIdle(); err != nil {
			t.Fatalf("RunUntilIdle: %v", err)
		}
		v, up := storageView(t, s)
		if !up || v.Recovering || v.Busy {
			t.Fatalf("final view up=%v %+v", up, v)
		}
		return s.TraceHash(), s.StateHash(), h.responseCount()
	}
	traceA, stateA, responsesA := run()
	traceB, stateB, responsesB := run()
	if responsesA != len(requests) || responsesB != len(requests) {
		t.Fatalf("responses = %d/%d, want %d", responsesA, responsesB, len(requests))
	}
	if traceA != traceB || stateA != stateB {
		t.Fatalf("same seed diverged: trace %016x/%016x state %016x/%016x",
			traceA, traceB, stateA, stateB)
	}
}

func TestSimStaleCompactionIOAfterRestartIgnored(t *testing.T) {
	var trace bytes.Buffer
	requests := []Request{writeReq(1, 0, putOp("a", "1")), writeReq(2, 0, putOp("b", "2"))}
	s, h := newStorageSimConfigured(t, compactionTestConfig(), requests,
		func(sc *sim.Config) {
			sc.Trace = &trace
			sc.TraceLevel = sim.TraceDecisions
		})
	runToStoragePhase(t, s, PhaseCompactWrite)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	if got := h.responseCount(); got != 2 {
		t.Fatalf("responses = %d, want 2", got)
	}
	assertAckedKeys(t, s, map[string]string{"a": "1", "b": "2"})
	if !strings.Contains(trace.String(), "reason=stale") {
		t.Fatalf("trace does not record a dropped stale compaction completion")
	}
}

// TestFlushCrashAfterManifestDurableBeforeInstall uses the manual disk to make
// the manifest sync durable without delivering its completion callback.
func TestFlushCrashAfterManifestDurableBeforeInstall(t *testing.T) {
	env := newTestEnv(1)
	cfg := flushTestConfig()
	factory := NewFactory(cfg)
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	env.completeUntilPhase(t, n, PhaseFlushManifestSync)
	env.syncAll()
	env.crash()

	n = bootTestNode(t, env, factory)
	v := n.View()
	if len(v.Tables) != 1 || v.LastFlushedSeq != 1 || v.ActiveEntries != 0 {
		t.Fatalf("recovery did not load the committed flush: %+v", v)
	}
	if e := v.KV["a"]; !bytes.Equal(e.Value, []byte("1")) {
		t.Fatalf("KV[a] = %+v, want 1", e)
	}
	if v.ManifestGeneration != 2 {
		t.Fatalf("manifest generation = %d, want 2", v.ManifestGeneration)
	}
}

func TestCompactionCrashAfterManifestDurableBeforeInstall(t *testing.T) {
	env := newTestEnv(1)
	cfg := compactionTestConfig()
	factory := NewFactory(cfg)
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1")))
	env.completeAll(t, n)
	sendTestRequest(t, n, 2, writeReq(2, 0, putOp("b", "2")))
	env.completeUntilPhase(t, n, PhaseCompactManifestSync)
	env.syncAll()
	env.crash()

	n = bootTestNode(t, env, factory)
	v := n.View()
	if len(v.Tables) != 1 || v.LastFlushedSeq != 2 || v.ActiveEntries != 0 {
		t.Fatalf("recovery did not load the compacted table: %+v", v)
	}
	if len(v.KV) != 2 || string(v.KV["a"].Value) != "1" || string(v.KV["b"].Value) != "2" {
		t.Fatalf("KV after compacted recovery = %v", v.KV)
	}
	if v.Compactions != 0 {
		t.Fatalf("compaction counter after restart = %d, want 0", v.Compactions)
	}
}

func TestCompactionTombstoneCrashAfterManifestDurable(t *testing.T) {
	env := newTestEnv(1)
	cfg := compactionTestConfig()
	factory := NewFactory(cfg)
	n := bootTestNode(t, env, factory)
	sendTestRequest(t, n, 2, writeReq(1, 0, putOp("a", "1"), putOp("b", "2")))
	env.completeAll(t, n)
	sendTestRequest(t, n, 2, writeReq(2, 0, deleteOp("a")))
	env.completeUntilPhase(t, n, PhaseCompactManifestSync)
	env.syncAll()
	env.crash()

	n = bootTestNode(t, env, factory)
	v := n.View()
	if len(v.Tables) != 1 || v.ActiveEntries != 0 {
		t.Fatalf("recovery did not load the compacted tombstone result: %+v", v)
	}
	if _, ok := v.KV["a"]; ok {
		t.Fatalf("deleted key a was resurrected after a durable compaction")
	}
	if string(v.KV["b"].Value) != "2" {
		t.Fatalf("KV[b] = %q, want 2", v.KV["b"].Value)
	}
}
