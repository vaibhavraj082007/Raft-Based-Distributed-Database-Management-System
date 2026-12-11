package scenarios

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

var (
	kvSeeds     = flag.Int("kv-seeds", 50, "number of seeds for TestKVMultiSeed and TestKVChaosCoverage")
	kvSeedStart = flag.Int("kv-seed-start", 1, "first seed for TestKVMultiSeed and TestKVChaosCoverage")
)

func newKVWithTrace(t *testing.T, seed uint64, end sim.Tick) (*KVRun, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	run, err := NewKVScenario(sim.Config{
		Seed:     seed,
		Scenario: KVScenario,
		Trace:    &buf,
	}, end)
	if err != nil {
		t.Fatalf("NewKVScenario: %v", err)
	}
	return run, &buf
}

func runKV(t *testing.T, seed uint64, end sim.Tick) (string, uint64, uint64) {
	t.Helper()
	run, buf := newKVWithTrace(t, seed, end)
	if err := run.Sim.RunUntil(end); err != nil {
		t.Fatalf("seed %d: %v", seed, err)
	}
	return buf.String(), run.Sim.TraceHash(), run.Sim.StateHash()
}

func kvReplay(seed uint64) string {
	return fmt.Sprintf("go run ./cmd/simctl -seed %d -scenario kv -ticks %d -trace", seed, DefaultKVEnd)
}

func TestKVSameSeedProducesIdenticalTrace(t *testing.T) {
	const seed = 42
	trace0, hash0, state0 := runKV(t, seed, DefaultKVEnd)
	for i := 1; i < 3; i++ {
		trace, hash, state := runKV(t, seed, DefaultKVEnd)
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

func TestKVInterleaved(t *testing.T) {
	solo, soloBuf := newKVWithTrace(t, 42, DefaultKVEnd)
	if err := solo.Sim.RunUntil(DefaultKVEnd); err != nil {
		t.Fatalf("solo run: %v", err)
	}
	a, aBuf := newKVWithTrace(t, 42, DefaultKVEnd)
	b, bBuf := newKVWithTrace(t, 42, DefaultKVEnd)
	for tick := sim.Tick(50); tick <= DefaultKVEnd; tick += 50 {
		if err := a.Sim.RunUntil(tick); err != nil {
			t.Fatalf("a RunUntil(%d): %v", tick, err)
		}
		if err := b.Sim.RunUntil(tick); err != nil {
			t.Fatalf("b RunUntil(%d): %v", tick, err)
		}
		if a.Sim.StateHash() != b.Sim.StateHash() {
			t.Fatalf("interleaved state hashes differ at t=%d: %016x vs %016x",
				tick, a.Sim.StateHash(), b.Sim.StateHash())
		}
	}
	if aBuf.String() != soloBuf.String() {
		t.Fatalf("interleaved a trace differs\n%s", firstDiff(soloBuf.String(), aBuf.String()))
	}
	if bBuf.String() != soloBuf.String() {
		t.Fatalf("interleaved b trace differs\n%s", firstDiff(soloBuf.String(), bBuf.String()))
	}
}

func TestKVDifferentSeedsDiffer(t *testing.T) {
	trace1, hash1, state1 := runKV(t, 1, DefaultKVEnd)
	trace2, hash2, state2 := runKV(t, 2, DefaultKVEnd)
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

func TestKVGoldenTraceSeed42(t *testing.T) {
	run, buf := newKVWithTrace(t, 42, DefaultKVEnd)
	if err := run.Sim.RunUntil(DefaultKVEnd); err != nil {
		t.Fatalf("RunUntil: %v", err)
	}
	path := filepath.Join("..", "..", "testdata", "stage4", "kv-seed-42.trace")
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
		t.Fatalf("read golden trace: %v (regenerate with go test ./internal/scenarios -run TestKVGoldenTraceSeed42 -update)", err)
	}
	if got := buf.String(); got != string(want) {
		t.Fatalf("golden trace mismatch\n%s", firstDiff(string(want), got))
	}
}

func TestKVSameSeedAcrossProcesses(t *testing.T) {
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
	args := []string{"-seed", "42", "-scenario", "kv", "-ticks", "500", "-trace"}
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
	for _, want := range []string{"status=ok", "scenario=kv", "nodes=8", "trace-hash=", "state-hash="} {
		if !bytes.Contains(first, []byte(want)) {
			t.Fatalf("CLI output missing %q:\n%s", want, first)
		}
	}
}

func TestKVReplayPrefixIndependentOfEnd(t *testing.T) {
	short, shortBuf := newKVWithTrace(t, 42, 100)
	if err := short.Sim.RunUntil(100); err != nil {
		t.Fatalf("short run: %v", err)
	}
	long, longBuf := newKVWithTrace(t, 42, DefaultKVEnd)
	if err := long.Sim.RunUntil(DefaultKVEnd); err != nil {
		t.Fatalf("long run: %v", err)
	}
	if !strings.HasPrefix(longBuf.String(), shortBuf.String()) {
		t.Fatalf("long trace does not extend the short trace\n%s",
			firstDiff(shortBuf.String(), longBuf.String()[:min(len(longBuf.String()), len(shortBuf.String()))]))
	}
}

func TestKVFinalState(t *testing.T) {
	run, _ := newKVWithTrace(t, 42, DefaultKVEnd)
	if err := run.Sim.RunUntil(DefaultKVEnd); err != nil {
		t.Fatalf("RunUntil: %v", err)
	}
	if err := run.Progress.Err(); err != nil {
		t.Fatalf("progress: %v", err)
	}
	for _, id := range serverIDs() {
		if !run.Sim.IsUp(id) {
			t.Fatalf("kv node %d is down at end", id)
		}
		node, _ := run.Sim.Node(id)
		v := node.(*kv.Node).View()
		if !v.CaughtUp || v.LogicalHash == 0 {
			t.Fatalf("node %d view = %+v", id, v)
		}
	}
}

func TestKVMultiSeed(t *testing.T) {
	seeds := *kvSeeds
	if seeds < 1 {
		t.Fatalf("kv-seeds = %d, must be >= 1", seeds)
	}
	if *kvSeedStart < 1 {
		t.Fatalf("kv-seed-start = %d, must be >= 1", *kvSeedStart)
	}
	for seed := *kvSeedStart; seed < *kvSeedStart+seeds; seed++ {
		run, _ := newKVWithTrace(t, uint64(seed), DefaultKVEnd)
		if err := run.Sim.RunUntil(DefaultKVEnd); err != nil {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, err, kvReplay(uint64(seed)))
		}
		if seed%1000 == 0 {
			t.Logf("kv: %d seeds completed", seed)
		}
	}
}

// TestKVSeed350FinalCheck and TestKVSeed920FinalCheck are the regressions for
// S4-003: the tick-480 final check found a restarted replica's storage apply
// backlog still draining because the tiny storage thresholds forced a flush or
// compaction on almost every applied batch.
func TestKVSeed350FinalCheck(t *testing.T) {
	run, _ := newKVWithTrace(t, 350, DefaultKVEnd)
	if err := run.Sim.RunUntil(DefaultKVEnd); err != nil {
		t.Fatalf("seed 350: %v\nreplay: %s", err, kvReplay(350))
	}
}

func TestKVSeed920FinalCheck(t *testing.T) {
	run, _ := newKVWithTrace(t, 920, DefaultKVEnd)
	if err := run.Sim.RunUntil(DefaultKVEnd); err != nil {
		t.Fatalf("seed 920: %v\nreplay: %s", err, kvReplay(920))
	}
}

func TestKVChaosCoverage(t *testing.T) {
	if raceDetector {
		t.Skip("coverage needs the full seed sweep; normal builds cover it")
	}
	seeds := *kvSeeds
	if seeds < 1 {
		t.Fatalf("kv-seeds = %d, must be >= 1", seeds)
	}
	if *kvSeedStart < 1 {
		t.Fatalf("kv-seed-start = %d, must be >= 1", *kvSeedStart)
	}
	total := make(map[string]int)
	for seed := *kvSeedStart; seed < *kvSeedStart+seeds; seed++ {
		run, _ := newKVWithTrace(t, uint64(seed), DefaultKVEnd)
		if err := run.Sim.RunUntil(DefaultKVEnd); err != nil {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, err, kvReplay(uint64(seed)))
		}
		for _, counter := range run.Progress.Coverage() {
			total[counter.Name] += counter.Count
		}
		if run.Progress.dedupSeen {
			total["dedup-hits"]++
		}
	}
	required := []string{
		"crashes", "restarts", "isolations", "partitions", "drop-changes",
		"latency-changes", "storage-phase-crashes", "writes", "reads", "deletes",
		"multi-ops", "cas-aborts", "retries", "not-leader", "retry-responses",
		"completed", "leaders-seen", "dedup-hits",
	}
	for _, name := range required {
		if total[name] == 0 {
			t.Fatalf("coverage counter %q never fired across %d seeds: %+v", name, seeds, total)
		}
	}
}
