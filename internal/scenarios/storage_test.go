package scenarios

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

var storageSeeds = flag.Int("storage-seeds", 50, "number of seeds for TestStorageMultiSeed and TestStorageChaosCoverage")

func newStorageWithTrace(t *testing.T, seed uint64, end sim.Tick) (*sim.Sim, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	s, err := NewStorage(sim.Config{
		Seed:     seed,
		Scenario: StorageScenario,
		Trace:    &buf,
	}, end)
	if err != nil {
		t.Fatalf("NewStorage: %v", err)
	}
	return s, &buf
}

func runStorage(t *testing.T, seed uint64, end sim.Tick) (string, uint64, uint64) {
	t.Helper()
	s, buf := newStorageWithTrace(t, seed, end)
	if err := s.RunUntil(end); err != nil {
		t.Fatalf("seed %d: %v", seed, err)
	}
	return buf.String(), s.TraceHash(), s.StateHash()
}

func storageReplay(seed uint64) string {
	return fmt.Sprintf("go run ./cmd/simctl -seed %d -scenario storage -ticks %d -trace", seed, DefaultStorageEnd)
}

func TestStorageSameSeedProducesIdenticalTrace(t *testing.T) {
	const seed = 42
	trace0, hash0, state0 := runStorage(t, seed, DefaultStorageEnd)
	for i := 1; i < 3; i++ {
		trace, hash, state := runStorage(t, seed, DefaultStorageEnd)
		if trace != trace0 {
			t.Fatalf("run %d trace differs\n%s", i, firstDiff(trace0, trace))
		}
		if hash != hash0 {
			t.Fatalf("run %d trace hash = %016x, want %016x", i, hash, hash0)
		}
		if state != state0 {
			t.Fatalf("run %d state hash = %016x, want %016x", i, state, state0)
		}
	}
}

func TestStorageInterleavedSimsDoNotShareState(t *testing.T) {
	solo, soloBuf := newStorageWithTrace(t, 42, DefaultStorageEnd)
	if err := solo.RunUntil(DefaultStorageEnd); err != nil {
		t.Fatalf("solo run: %v", err)
	}

	a, aBuf := newStorageWithTrace(t, 42, DefaultStorageEnd)
	b, bBuf := newStorageWithTrace(t, 42, DefaultStorageEnd)
	for tick := sim.Tick(50); tick <= DefaultStorageEnd; tick += 50 {
		if err := a.RunUntil(tick); err != nil {
			t.Fatalf("a RunUntil(%d): %v", tick, err)
		}
		if err := b.RunUntil(tick); err != nil {
			t.Fatalf("b RunUntil(%d): %v", tick, err)
		}
		if a.StateHash() != b.StateHash() {
			t.Fatalf("interleaved state hashes differ at t=%d: %016x vs %016x",
				tick, a.StateHash(), b.StateHash())
		}
	}
	if a.TraceHash() != solo.TraceHash() || b.TraceHash() != solo.TraceHash() {
		t.Fatalf("interleaved trace hashes %016x/%016x differ from solo %016x",
			a.TraceHash(), b.TraceHash(), solo.TraceHash())
	}
	if aBuf.String() != soloBuf.String() {
		t.Fatalf("interleaved a trace differs\n%s", firstDiff(soloBuf.String(), aBuf.String()))
	}
	if bBuf.String() != soloBuf.String() {
		t.Fatalf("interleaved b trace differs\n%s", firstDiff(soloBuf.String(), bBuf.String()))
	}
}

func TestStorageDifferentSeedsDiffer(t *testing.T) {
	trace1, hash1, state1 := runStorage(t, 1, DefaultStorageEnd)
	trace2, hash2, state2 := runStorage(t, 2, DefaultStorageEnd)
	if trace1 == trace2 {
		t.Fatal("seeds 1 and 2 produced identical traces")
	}
	if hash1 == hash2 {
		t.Fatalf("seeds 1 and 2 produced the same trace hash %016x", hash1)
	}
	if state1 == state2 {
		t.Fatalf("seeds 1 and 2 produced the same state hash %016x", state1)
	}
}

func TestStorageGoldenTraceSeed42(t *testing.T) {
	s, buf := newStorageWithTrace(t, 42, DefaultStorageEnd)
	if err := s.RunUntil(DefaultStorageEnd); err != nil {
		t.Fatalf("RunUntil: %v", err)
	}
	path := filepath.Join("..", "..", "testdata", "stage3", "storage-seed-42.trace")
	if *updateGolden {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir golden dir: %v", err)
		}
		if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
			t.Fatalf("write golden trace: %v", err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden trace: %v (regenerate with go test ./internal/scenarios -run TestStorageGoldenTraceSeed42 -update)", err)
	}
	if got := buf.String(); got != string(want) {
		t.Fatalf("golden trace mismatch\n%s", firstDiff(string(want), got))
	}
}

func TestStorageSameSeedAcrossProcesses(t *testing.T) {
	goTool, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go tool not available")
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("module root: %v", err)
	}
	bin := filepath.Join(t.TempDir(), "simctl")
	build := exec.Command(goTool, "build", "-o", bin, "./cmd/simctl")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build simctl: %v\n%s", err, out)
	}

	args := []string{"-seed", "42", "-scenario", "storage", "-ticks", "400", "-trace"}
	first, err := runSimctl(bin, args...)
	if err != nil {
		t.Fatalf("first run: %v", err)
	}
	second, err := runSimctl(bin, args...)
	if err != nil {
		t.Fatalf("second run: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Fatalf("same seed produced different CLI output\nfirst:\n%s\nsecond:\n%s", first, second)
	}
	for _, want := range []string{"status=ok", "scenario=storage", "nodes=2", "trace-hash=", "state-hash="} {
		if !bytes.Contains(first, []byte(want)) {
			t.Fatalf("CLI output missing %q:\n%s", want, first)
		}
	}
}

func TestStorageReplayPrefixIndependentOfEnd(t *testing.T) {
	short, shortBuf := newStorageWithTrace(t, 42, 100)
	if err := short.RunUntil(100); err != nil {
		t.Fatalf("short run: %v", err)
	}
	long, longBuf := newStorageWithTrace(t, 42, DefaultStorageEnd)
	if err := long.RunUntil(DefaultStorageEnd); err != nil {
		t.Fatalf("long run: %v", err)
	}
	if !strings.HasPrefix(longBuf.String(), shortBuf.String()) {
		t.Fatalf("long trace does not extend the short trace\n%s",
			firstDiff(shortBuf.String(), longBuf.String()[:min(len(longBuf.String()), len(shortBuf.String()))]))
	}
}

func TestStorageFinalState(t *testing.T) {
	s, _ := newStorageWithTrace(t, 42, DefaultStorageEnd)
	if err := s.RunUntil(DefaultStorageEnd); err != nil {
		t.Fatalf("RunUntil: %v", err)
	}
	if !s.IsUp(StorageNodeID) {
		t.Fatalf("storage node %d is down at end", StorageNodeID)
	}
	v, ok := storageView(s)
	if !ok {
		t.Fatalf("storage node %d has no view", StorageNodeID)
	}
	if v.Recovering {
		t.Fatalf("storage node %d is still recovering in phase %s", v.ID, v.Phase)
	}
	if v.Busy || v.Phase != storage.PhaseIdle || v.Inflight || v.QueueDepth != 0 {
		t.Fatalf("storage node %d is not idle: busy=%t phase=%s inflight=%t queued=%d",
			v.ID, v.Busy, v.Phase, v.Inflight, v.QueueDepth)
	}
	client := storageClientNode(s)
	if client == nil {
		t.Fatalf("client node %d is down", StorageClientID)
	}
	if client.progress.maxFlushes < 1 {
		t.Fatalf("lifetime flushes = %d, want at least 1", client.progress.maxFlushes)
	}
	if client.progress.maxCompactions < 1 {
		t.Fatalf("lifetime compactions = %d, want at least 1", client.progress.maxCompactions)
	}
	if v.ManifestGeneration < 2 {
		t.Fatalf("final manifest generation = %d, want at least 2", v.ManifestGeneration)
	}
	if v.LastDurableSeq != v.LastAppliedSeq {
		t.Fatalf("final durable seq %d != applied seq %d", v.LastDurableSeq, v.LastAppliedSeq)
	}
	if v.LastAppliedSeq < v.LastFlushedSeq {
		t.Fatalf("final applied seq %d < flushed seq %d", v.LastAppliedSeq, v.LastFlushedSeq)
	}

	if err := client.CheckFinal(); err != nil {
		t.Fatalf("client final state: %v", err)
	}
	if err := client.oracle.Check(v); err != nil {
		t.Fatalf("oracle final state: %v", err)
	}
	if client.acked == 0 {
		t.Fatal("client acknowledged no writes")
	}
	if client.crashes == 0 {
		t.Fatal("scenario performed no crashes")
	}
	t.Logf("seed 42 final: flushes=%d compactions=%d generation=%d seq=%d/%d acked=%d sent=%d gets=%d probes=%d crashes=%d",
		client.progress.maxFlushes, client.progress.maxCompactions, v.ManifestGeneration, v.LastFlushedSeq, v.LastAppliedSeq,
		client.acked, client.sent, client.gets, client.probes, client.crashes)
}

func TestStorageSeed1005FinalCompaction(t *testing.T) {
	s, _ := newStorageWithTrace(t, 1005, DefaultStorageEnd)
	if err := s.RunUntil(DefaultStorageEnd); err != nil {
		t.Fatalf("seed 1005: %v\nreplay: %s", err, storageReplay(1005))
	}
	client := storageClientNode(s)
	if client == nil {
		t.Fatal("client is down")
	}
	if client.progress.maxCompactions < 1 {
		t.Fatalf("seed 1005 committed no compaction (flushes=%d)",
			client.progress.maxFlushes)
	}
	if _, ok := storageView(s); !ok {
		t.Fatal("storage has no view")
	}
}

func TestStorageMultiSeed(t *testing.T) {
	n := *storageSeeds
	if n < 1 {
		t.Fatalf("-storage-seeds must be >= 1, got %d", n)
	}
	for seed := 1; seed <= n; seed++ {
		s, err := NewStorage(sim.Config{
			Seed:     uint64(seed),
			Scenario: StorageScenario,
		}, DefaultStorageEnd)
		if err != nil {
			t.Fatalf("seed %d setup: %v\nreplay: %s", seed, err, storageReplay(uint64(seed)))
		}
		if err := s.RunUntil(DefaultStorageEnd); err != nil {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, err, storageReplay(uint64(seed)))
		}
		if !s.IsUp(StorageNodeID) {
			t.Fatalf("seed %d: storage node is down at end\nreplay: %s", seed, storageReplay(uint64(seed)))
		}
		v, ok := storageView(s)
		if !ok || v.Recovering || v.Busy || v.Phase != storage.PhaseIdle || v.QueueDepth != 0 {
			t.Fatalf("seed %d: storage is not idle/recovered: ok=%t view=%+v\nreplay: %s",
				seed, ok, v, storageReplay(uint64(seed)))
		}
		client := storageClientNode(s)
		if client == nil {
			t.Fatalf("seed %d: client is down\nreplay: %s", seed, storageReplay(uint64(seed)))
		}
		if err := client.CheckFinal(); err != nil {
			t.Fatalf("seed %d: client: %v\nreplay: %s", seed, err, storageReplay(uint64(seed)))
		}
		if err := client.oracle.Check(v); err != nil {
			t.Fatalf("seed %d: oracle: %v\nreplay: %s", seed, err, storageReplay(uint64(seed)))
		}
		if seed%1000 == 0 {
			t.Logf("storage multi-seed progress: %d/%d", seed, n)
		}
	}
}

func TestStorageChaosCoverage(t *testing.T) {
	n := *storageSeeds
	if n < 1 {
		t.Fatalf("-storage-seeds must be >= 1, got %d", n)
	}
	want := []string{
		"wal-append", "wal-sync",
		"flush-write", "flush-sync",
		"flush-manifest-write", "flush-manifest-sync",
		"compact-write", "compact-sync",
		"compact-manifest-write", "compact-manifest-sync",
	}
	seen := make(map[string]uint64)
	for seed := 1; seed <= n; seed++ {
		s, err := NewStorage(sim.Config{
			Seed:     uint64(seed),
			Scenario: StorageScenario,
		}, DefaultStorageEnd)
		if err != nil {
			t.Fatalf("seed %d setup: %v", seed, err)
		}
		if err := s.RunUntil(DefaultStorageEnd); err != nil {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, err, storageReplay(uint64(seed)))
		}
		for phase, count := range storageCrashPhases(s) {
			seen[phase] += count
		}
	}
	var missing []string
	for _, phase := range want {
		if seen[phase] == 0 {
			missing = append(missing, phase)
		}
	}
	if len(missing) > 0 {
		keys := make([]string, 0, len(seen))
		for phase := range seen {
			keys = append(keys, phase)
		}
		sort.Strings(keys)
		var counts []string
		for _, phase := range keys {
			counts = append(counts, fmt.Sprintf("%s=%d", phase, seen[phase]))
		}
		t.Fatalf("crash phases not covered across %d seeds: %s\nseen: %s",
			n, strings.Join(missing, ", "), strings.Join(counts, " "))
	}
	t.Logf("crash coverage across %d seeds: %v", n, seen)
}

func fakeStorageViewSource(v storage.View) storage.ViewSource {
	return func(*sim.Sim, sim.NodeID) (storage.View, bool) { return v, true }
}

func TestStorageInvariantCatchesLostAck(t *testing.T) {
	o := storage.NewOracle()
	if err := o.Ack(storage.Batch{Ops: []storage.Op{{Kind: storage.OpPut, Key: []byte("a"), Value: []byte("1")}}}); err != nil {
		t.Fatalf("Ack: %v", err)
	}
	v := storage.View{KV: map[string]storage.Entry{}}
	err := storage.NewOracleInvariantWithSource(1, o, fakeStorageViewSource(v)).Check(nil)
	if err == nil || !strings.Contains(err.Error(), "acknowledged key") {
		t.Fatalf("lost ack error = %v", err)
	}
}

func TestStorageInvariantCatchesPartialBatch(t *testing.T) {
	o := storage.NewOracle()
	batch := storage.Batch{Ops: []storage.Op{
		{Kind: storage.OpPut, Key: []byte("a"), Value: []byte("1")},
		{Kind: storage.OpPut, Key: []byte("b"), Value: []byte("2")},
	}}
	if err := o.BeginUncertain(batch); err != nil {
		t.Fatalf("BeginUncertain: %v", err)
	}
	v := storage.View{KV: map[string]storage.Entry{
		"a": {Value: []byte("1")},
	}}
	err := storage.NewOracleInvariantWithSource(1, o, fakeStorageViewSource(v)).Check(nil)
	if err == nil || !strings.Contains(err.Error(), "atomicity") {
		t.Fatalf("partial batch error = %v", err)
	}
}

func TestStorageInvariantCatchesResurrectedTombstone(t *testing.T) {
	o := storage.NewOracle()
	if err := o.Ack(storage.Batch{Ops: []storage.Op{
		{Kind: storage.OpPut, Key: []byte("a"), Value: []byte("1")},
	}}); err != nil {
		t.Fatalf("Ack put: %v", err)
	}
	if err := o.Ack(storage.Batch{Ops: []storage.Op{
		{Kind: storage.OpDelete, Key: []byte("a")},
	}}); err != nil {
		t.Fatalf("Ack delete: %v", err)
	}
	v := storage.View{KV: map[string]storage.Entry{"a": {Value: []byte("1")}}}
	err := storage.NewTombstoneInvariantWithSource(1, o, fakeStorageViewSource(v)).Check(nil)
	if err == nil || !strings.Contains(err.Error(), "deleted key") {
		t.Fatalf("resurrected tombstone error = %v", err)
	}
}

func TestStorageTombstoneInvariantAllowsUncertainReput(t *testing.T) {
	o := storage.NewOracle()
	if err := o.Ack(storage.Batch{Ops: []storage.Op{
		{Kind: storage.OpPut, Key: []byte("a"), Value: []byte("1")},
	}}); err != nil {
		t.Fatalf("Ack put: %v", err)
	}
	if err := o.Ack(storage.Batch{Ops: []storage.Op{
		{Kind: storage.OpDelete, Key: []byte("a")},
	}}); err != nil {
		t.Fatalf("Ack delete: %v", err)
	}
	if err := o.BeginUncertain(storage.Batch{Ops: []storage.Op{
		{Kind: storage.OpPut, Key: []byte("a"), Value: []byte("2")},
	}}); err != nil {
		t.Fatalf("BeginUncertain: %v", err)
	}
	v := storage.View{KV: map[string]storage.Entry{"a": {Value: []byte("2")}}}
	if err := storage.NewTombstoneInvariantWithSource(1, o, fakeStorageViewSource(v)).Check(nil); err != nil {
		t.Fatalf("uncertain re-put rejected by tombstone invariant: %v", err)
	}
	if err := storage.NewOracleInvariantWithSource(1, o, fakeStorageViewSource(v)).Check(nil); err != nil {
		t.Fatalf("uncertain re-put rejected by oracle invariant: %v", err)
	}
}

func TestStorageInvariantCatchesExtraKey(t *testing.T) {
	o := storage.NewOracle()
	v := storage.View{KV: map[string]storage.Entry{"extra": {Value: []byte("x")}}}
	err := storage.NewOracleInvariantWithSource(1, o, fakeStorageViewSource(v)).Check(nil)
	if err == nil || !strings.Contains(err.Error(), "never acknowledged") {
		t.Fatalf("extra key error = %v", err)
	}
}

func TestStorageInvariantCatchesMetadataRegression(t *testing.T) {
	base := storage.View{
		ID:                 1,
		Incarnation:        1,
		ManifestGeneration: 3,
		LastFlushedSeq:     5,
		LastAppliedSeq:     5,
		LastDurableSeq:     5,
		AppliedIndex:       5,
		NextBatchSeq:       6,
	}
	regressed := base
	regressed.ManifestGeneration = 2
	views := []storage.View{base, regressed}
	source := func(*sim.Sim, sim.NodeID) (storage.View, bool) {
		v := views[0]
		views = views[1:]
		return v, true
	}
	inv := storage.NewMetadataInvariantWithSource(1, source)
	if err := inv.Check(nil); err != nil {
		t.Fatalf("first metadata check: %v", err)
	}
	err := inv.Check(nil)
	if err == nil || !strings.Contains(err.Error(), "manifest generation went backwards") {
		t.Fatalf("metadata regression error = %v", err)
	}
}

func TestStorageInvariantCatchesUnrelatedResurrectedTombstoneDuringUncertainty(t *testing.T) {
	o := storage.NewOracle()
	if err := o.Ack(storage.Batch{Ops: []storage.Op{
		{Kind: storage.OpPut, Key: []byte("a"), Value: []byte("1")},
		{Kind: storage.OpPut, Key: []byte("b"), Value: []byte("1")},
	}}); err != nil {
		t.Fatalf("Ack puts: %v", err)
	}
	if err := o.Ack(storage.Batch{Ops: []storage.Op{
		{Kind: storage.OpDelete, Key: []byte("a")},
	}}); err != nil {
		t.Fatalf("Ack delete: %v", err)
	}
	if err := o.BeginUncertain(storage.Batch{Ops: []storage.Op{
		{Kind: storage.OpPut, Key: []byte("b"), Value: []byte("2")},
	}}); err != nil {
		t.Fatalf("BeginUncertain: %v", err)
	}
	v := storage.View{KV: map[string]storage.Entry{
		"a": {Value: []byte("1")},
		"b": {Value: []byte("2")},
	}}
	err := storage.NewTombstoneInvariantWithSource(1, o, fakeStorageViewSource(v)).Check(nil)
	if err == nil || !strings.Contains(err.Error(), "deleted key") {
		t.Fatalf("unrelated resurrected tombstone error = %v", err)
	}
}

func TestStorageInvariantCatchesCorruptedSnapshot(t *testing.T) {
	v := storage.View{
		ID:                 1,
		Incarnation:        1,
		ManifestGeneration: 1,
		LastFlushedSeq:     5,
		LastAppliedSeq:     5,
		LastDurableSeq:     5,
		AppliedIndex:       5,
		NextBatchSeq:       6,
		NextSSTID:          1,
		NextWALID:          2,
		WAL: []storage.WALInfo{
			{ID: 1, Size: 64, ValidEnd: 128},
		},
	}
	err := storage.NewChecksumsInvariantWithSource(1, fakeStorageViewSource(v)).Check(nil)
	if err == nil || !strings.Contains(err.Error(), "valid end") {
		t.Fatalf("corrupted snapshot error = %v", err)
	}
}

func TestStorageInvariantCatchesCorruptedRead(t *testing.T) {
	reads := &storageReadState{}
	reads.fail(fmt.Errorf("get returned the wrong value"))
	err := storage.NewReadInvariant(reads).Check(nil)
	if err == nil || !strings.Contains(err.Error(), "wrong value") {
		t.Fatalf("read invariant error = %v", err)
	}
}

func TestStorageInvariantCatchesInvalidTableMetadata(t *testing.T) {
	v := storage.View{
		ID:                 1,
		Incarnation:        1,
		ManifestGeneration: 2,
		LastFlushedSeq:     5,
		LastAppliedSeq:     5,
		LastDurableSeq:     5,
		AppliedIndex:       5,
		NextBatchSeq:       6,
		NextSSTID:          2,
		NextWALID:          1,
		Tables: []storage.TableInfo{{
			ID:             1,
			MinSeq:         1,
			MaxSeq:         9,
			EntryCount:     1,
			TombstoneCount: 0,
			FileSize:       64,
			SmallestKey:    []byte("a"),
			LargestKey:     []byte("a"),
		}},
	}
	err := storage.NewChecksumsInvariantWithSource(1, fakeStorageViewSource(v)).Check(nil)
	if err == nil || !strings.Contains(err.Error(), "max sequence") {
		t.Fatalf("invalid table metadata error = %v", err)
	}
}
