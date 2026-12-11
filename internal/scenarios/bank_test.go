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
	bankSeeds     = flag.Int("bank-seeds", 50, "number of seeds for TestBankMultiSeed and TestBankChaosCoverage")
	bankSeedStart = flag.Int("bank-seed-start", 1, "first seed for TestBankMultiSeed and TestBankChaosCoverage")
)

func newBankWithTrace(t *testing.T, seed uint64, end sim.Tick) (*BankRun, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	run, err := NewBankScenario(sim.Config{
		Seed:     seed,
		Scenario: BankScenario,
		Trace:    &buf,
	}, end)
	if err != nil {
		t.Fatalf("NewBankScenario: %v", err)
	}
	return run, &buf
}

func runBank(t *testing.T, seed uint64, end sim.Tick) (string, uint64, uint64) {
	t.Helper()
	run, buf := newBankWithTrace(t, seed, end)
	if err := run.Sim.RunUntil(end); err != nil {
		t.Fatalf("seed %d: %v", seed, err)
	}
	return buf.String(), run.Sim.TraceHash(), run.Sim.StateHash()
}

func bankReplay(seed uint64) string {
	return fmt.Sprintf("go run ./cmd/simctl -seed %d -scenario bank -ticks %d -trace", seed, DefaultBankEnd)
}

func TestBankSameSeedProducesIdenticalTrace(t *testing.T) {
	const seed = 42
	trace0, hash0, state0 := runBank(t, seed, DefaultBankEnd)
	for i := 1; i < 3; i++ {
		trace, hash, state := runBank(t, seed, DefaultBankEnd)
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

func TestBankInterleaved(t *testing.T) {
	solo, soloBuf := newBankWithTrace(t, 42, DefaultBankEnd)
	if err := solo.Sim.RunUntil(DefaultBankEnd); err != nil {
		t.Fatalf("solo run: %v", err)
	}
	a, aBuf := newBankWithTrace(t, 42, DefaultBankEnd)
	b, bBuf := newBankWithTrace(t, 42, DefaultBankEnd)
	for tick := sim.Tick(60); ; tick += 60 {
		if tick > DefaultBankEnd {
			tick = DefaultBankEnd
		}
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
		if tick == DefaultBankEnd {
			break
		}
	}
	if aBuf.String() != soloBuf.String() {
		t.Fatalf("interleaved a trace differs\n%s", firstDiff(soloBuf.String(), aBuf.String()))
	}
	if bBuf.String() != soloBuf.String() {
		t.Fatalf("interleaved b trace differs\n%s", firstDiff(soloBuf.String(), bBuf.String()))
	}
}

func TestBankDifferentSeedsDiffer(t *testing.T) {
	trace1, hash1, state1 := runBank(t, 1, DefaultBankEnd)
	trace2, hash2, state2 := runBank(t, 2, DefaultBankEnd)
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

func TestBankGoldenTraceSeed42(t *testing.T) {
	run, buf := newBankWithTrace(t, 42, DefaultBankEnd)
	if err := run.Sim.RunUntil(DefaultBankEnd); err != nil {
		t.Fatalf("RunUntil: %v", err)
	}
	path := filepath.Join("..", "..", "testdata", "stage4", "bank-seed-42.trace")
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
		t.Fatalf("read golden trace: %v (regenerate with go test ./internal/scenarios -run TestBankGoldenTraceSeed42 -update)", err)
	}
	if got := buf.String(); got != string(want) {
		t.Fatalf("golden trace mismatch\n%s", firstDiff(string(want), got))
	}
}

func TestBankSameSeedAcrossProcesses(t *testing.T) {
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
	args := []string{"-seed", "42", "-scenario", "bank", "-ticks", fmt.Sprintf("%d", DefaultBankEnd), "-trace"}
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
	for _, want := range []string{"status=ok", "scenario=bank", "nodes=9", "trace-hash=", "state-hash="} {
		if !bytes.Contains(first, []byte(want)) {
			t.Fatalf("CLI output missing %q:\n%s", want, first)
		}
	}
}

func TestBankReplayPrefixIndependentOfEnd(t *testing.T) {
	short, shortBuf := newBankWithTrace(t, 42, 150)
	if err := short.Sim.RunUntil(150); err != nil {
		t.Fatalf("short run: %v", err)
	}
	long, longBuf := newBankWithTrace(t, 42, DefaultBankEnd)
	if err := long.Sim.RunUntil(DefaultBankEnd); err != nil {
		t.Fatalf("long run: %v", err)
	}
	if !strings.HasPrefix(longBuf.String(), shortBuf.String()) {
		t.Fatalf("long trace does not extend the short trace\n%s",
			firstDiff(shortBuf.String(), longBuf.String()[:min(len(longBuf.String()), len(shortBuf.String()))]))
	}
}

func TestBankFinalState(t *testing.T) {
	run, _ := newBankWithTrace(t, 42, DefaultBankEnd)
	if err := run.Sim.RunUntil(DefaultBankEnd); err != nil {
		t.Fatalf("RunUntil: %v", err)
	}
	if err := run.Progress.Err(); err != nil {
		t.Fatalf("progress: %v", err)
	}
	views, err := bankConvergenceViews(run.Sim)
	if err != nil {
		t.Fatalf("convergence views: %v", err)
	}
	if err := CheckBankConvergence(views); err != nil {
		t.Fatalf("convergence: %v", err)
	}
	if run.Transfers.Len() == 0 {
		t.Fatal("no successful transfers")
	}
	for _, c := range run.clients {
		if c.pending != nil {
			t.Fatalf("client %d still has operation seq %d", c.id, c.pending.seq)
		}
		if c.err != nil {
			t.Fatalf("client %d: %v", c.id, c.err)
		}
	}
}

func TestBankMultiSeed(t *testing.T) {
	seeds := *bankSeeds
	if seeds < 1 {
		t.Fatalf("bank-seeds = %d, must be >= 1", seeds)
	}
	if *bankSeedStart < 1 {
		t.Fatalf("bank-seed-start = %d, must be >= 1", *bankSeedStart)
	}
	for seed := *bankSeedStart; seed < *bankSeedStart+seeds; seed++ {
		run, _ := newBankWithTrace(t, uint64(seed), DefaultBankEnd)
		if err := run.Sim.RunUntil(DefaultBankEnd); err != nil {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, err, bankReplay(uint64(seed)))
		}
		if seed%1000 == 0 {
			t.Logf("bank: %d seeds completed", seed)
		}
	}
}

// TestBankSeed20FinalCheck is the regression for S4-004: a follower that
// restarted in the forced-crash window was still draining its storage apply
// backlog at the tick-550 convergence check.
func TestBankSeed20FinalCheck(t *testing.T) {
	run, _ := newBankWithTrace(t, 20, DefaultBankEnd)
	if err := run.Sim.RunUntil(DefaultBankEnd); err != nil {
		t.Fatalf("seed 20: %v\nreplay: %s", err, bankReplay(20))
	}
}

// TestBankSeed5704FinalCheck is the regression for S4-005: the replica crashed
// at tick 120 replayed a 57-entry backlog and completed its final durable batch
// just after the old tick-550 convergence check.
func TestBankSeed5704FinalCheck(t *testing.T) {
	run, _ := newBankWithTrace(t, 5704, DefaultBankEnd)
	if err := run.Sim.RunUntil(DefaultBankEnd); err != nil {
		t.Fatalf("seed 5704: %v\nreplay: %s", err, bankReplay(5704))
	}
}

func TestBankChaosCoverage(t *testing.T) {
	if raceDetector {
		t.Skip("coverage needs the full seed sweep; normal builds cover it")
	}
	seeds := *bankSeeds
	if seeds < 1 {
		t.Fatalf("bank-seeds = %d, must be >= 1", seeds)
	}
	if *bankSeedStart < 1 {
		t.Fatalf("bank-seed-start = %d, must be >= 1", *bankSeedStart)
	}
	total := make(map[string]int)
	for seed := *bankSeedStart; seed < *bankSeedStart+seeds; seed++ {
		run, _ := newBankWithTrace(t, uint64(seed), DefaultBankEnd)
		if err := run.Sim.RunUntil(DefaultBankEnd); err != nil {
			t.Fatalf("seed %d: %v\nreplay: %s", seed, err, bankReplay(uint64(seed)))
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
		"latency-changes", "storage-phase-crashes", "reads", "writes",
		"cas-aborts", "transfers", "insufficient", "retries", "not-leader",
		"retry-responses", "completed", "leaders-seen", "dedup-hits",
	}
	for _, name := range required {
		if total[name] == 0 {
			t.Fatalf("coverage counter %q never fired across %d seeds: %+v", name, seeds, total)
		}
	}
}

// TestBankLinearizableShort runs a small 8-account, 2-client bank workload for
// Porcupine. It intentionally uses fewer nodes and no chaos so the history is
// cheap to check.
func TestBankLinearizableShort(t *testing.T) {
	const (
		nodes    = 3
		clients  = 2
		accounts = 8
	)
	ids := make([]sim.NodeID, nodes)
	for i := range ids {
		ids[i] = sim.NodeID(i + 1)
	}
	clientIDs := make([]sim.NodeID, clients)
	for i := range clientIDs {
		clientIDs[i] = sim.NodeID(nodes + 1 + i)
	}
	accountKeys := make([]string, accounts)
	initial := make(map[string][]byte, accounts)
	for i := range accountKeys {
		accountKeys[i] = fmt.Sprintf("short/acct/%03d", i)
		initial[accountKeys[i]] = encodeBalance(1000)
	}

	var buf bytes.Buffer
	s, err := sim.New(sim.Config{Seed: 7, Scenario: "bank-short", Trace: &buf})
	if err != nil {
		t.Fatalf("sim.New: %v", err)
	}
	history := &HistoryRecorder{}
	progress := &BankProgress{}
	transfers := NewTransferRecorder()
	for _, id := range ids {
		cfg := kv.Config{
			ID:                 id,
			Peers:              peersExcept(ids, id),
			InitialState:       initial,
			TrackApplied:       true,
			HeartbeatInterval:  3,
			ElectionTimeoutMin: 12,
			ElectionTimeoutMax: 24,
			MaxAppendEntries:   64,
		}
		if err := s.AddNode(id, kv.NewFactory(cfg)); err != nil {
			t.Fatalf("AddNode: %v", err)
		}
	}
	for i, id := range clientIDs {
		client := &bankClient{
			id:       id,
			index:    i,
			accounts: accountKeys,
			servers:  append([]sim.NodeID(nil), ids...),
			stop:     180,
			history:  history,
			progress: progress,
			ledger:   transfers,
		}
		if err := s.AddNode(id, func(env sim.Env) sim.Node {
			client.env = env
			return client
		}); err != nil {
			t.Fatalf("AddNode client: %v", err)
		}
	}
	if err := s.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := s.RunUntil(250); err != nil {
		t.Fatalf("run: %v", err)
	}
	if err := progress.Err(); err != nil {
		t.Fatalf("progress: %v", err)
	}
	records := history.Records()
	if len(records) == 0 {
		t.Fatal("no completed operations")
	}
	initialStrings := make(map[string]string, accounts)
	for key, value := range initial {
		initialStrings[key] = string(value)
	}
	checkKVHistoryWithModel(t, records, kvPorcupineModelWithInitial(initialStrings))
	if transfers.Len() == 0 {
		t.Fatal("no successful transfers")
	}
}
