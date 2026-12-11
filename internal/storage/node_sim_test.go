package storage

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"raftkv/internal/sim"
)

type testClient struct {
	env       sim.Env
	requests  []Request
	next      int
	responses []Response
}

func (c *testClient) Start() {
	c.sendNext()
}

func (c *testClient) sendNext() {
	if c.next >= len(c.requests) {
		return
	}
	req := c.requests[c.next]
	c.next++
	payload, err := EncodeRequest(req)
	if err != nil {
		panic(err)
	}
	c.env.Send(1, KindRequest, payload)
}

func (c *testClient) HandleMessage(msg sim.Message) {
	if msg.Kind != KindResponse {
		return
	}
	resp, err := DecodeResponse(msg.Payload)
	if err != nil {
		panic(err)
	}
	c.responses = append(c.responses, resp)
	c.sendNext()
}

func (c *testClient) HandleTimer(sim.TimerEvent) {}
func (c *testClient) HandleIO(sim.IOEvent)       {}

func (c *testClient) After(sim.Tick, uint64) sim.TimerID {
	panic("testClient: timers are not used")
}

func (c *testClient) CancelTimer(sim.TimerID) {}

type clientHandle struct {
	last *testClient
}

func newClientFactory(requests []Request) (sim.NodeFactory, *clientHandle) {
	h := &clientHandle{}
	factory := func(env sim.Env) sim.Node {
		c := &testClient{env: env, requests: requests}
		h.last = c
		return c
	}
	return factory, h
}

func (h *clientHandle) responseCount() int {
	if h.last == nil {
		return 0
	}
	return len(h.last.responses)
}

type rawClient struct {
	env       sim.Env
	payload   []byte
	responses []Response
}

func (c *rawClient) Start() {
	c.env.Send(1, KindRequest, c.payload)
}

func (c *rawClient) HandleMessage(msg sim.Message) {
	resp, err := DecodeResponse(msg.Payload)
	if err != nil {
		panic(err)
	}
	c.responses = append(c.responses, resp)
}

func (c *rawClient) HandleTimer(sim.TimerEvent) {}
func (c *rawClient) HandleIO(sim.IOEvent)       {}

func (c *rawClient) After(sim.Tick, uint64) sim.TimerID {
	panic("rawClient: timers are not used")
}

func (c *rawClient) CancelTimer(sim.TimerID) {}

func newStorageSim(t *testing.T, cfg Config, requests []Request) (*sim.Sim, *clientHandle) {
	t.Helper()
	return newStorageSimConfigured(t, cfg, requests, nil)
}

func newStorageSimConfigured(t *testing.T, cfg Config, requests []Request, configure func(*sim.Config)) (*sim.Sim, *clientHandle) {
	t.Helper()
	sc := sim.Config{
		Seed:     1,
		Scenario: "storage-test",
		Network:  sim.NetworkConfig{MinLatency: 1, MaxLatency: 1},
		Disk:     sim.DiskConfig{Latency: 1},
		MaxSteps: 10000,
		MaxTick:  10000,
	}
	if configure != nil {
		configure(&sc)
	}
	s, err := sim.New(sc)
	if err != nil {
		t.Fatalf("sim.New: %v", err)
	}
	if err := s.AddNode(1, NewFactory(cfg)); err != nil {
		t.Fatalf("AddNode(1): %v", err)
	}
	factory, handle := newClientFactory(requests)
	if err := s.AddNode(2, factory); err != nil {
		t.Fatalf("AddNode(2): %v", err)
	}
	if err := s.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return s, handle
}

func storageView(t *testing.T, s *sim.Sim) (View, bool) {
	t.Helper()
	node, up := s.Node(1)
	if !up {
		return View{}, false
	}
	n, ok := node.(*Node)
	if !ok {
		t.Fatalf("storage node is %T", node)
	}
	return n.View(), true
}

func runToStoragePhase(t *testing.T, s *sim.Sim, phase Phase) View {
	t.Helper()
	for i := 0; i < 2000; i++ {
		if v, up := storageView(t, s); up && v.Phase == phase {
			return v
		}
		if err := s.RunSteps(1); err != nil {
			t.Fatalf("run to %s: %v\ntrace tail: %v", phase, err, s.TraceTail(20))
		}
	}
	t.Fatalf("phase %s not reached\ntrace tail: %v", phase, s.TraceTail(20))
	return View{}
}

func runToClientResponses(t *testing.T, s *sim.Sim, h *clientHandle, want int) {
	t.Helper()
	for i := 0; i < 2000; i++ {
		if h.responseCount() >= want {
			return
		}
		if err := s.RunSteps(1); err != nil {
			t.Fatalf("run to %d responses: %v\ntrace tail: %v", want, err, s.TraceTail(20))
		}
	}
	t.Fatalf("client responses = %d, want %d\ntrace tail: %v",
		h.responseCount(), want, s.TraceTail(20))
}

func crashAndRestartStorage(t *testing.T, s *sim.Sim) {
	t.Helper()
	if err := s.Crash(1); err != nil {
		t.Fatalf("Crash: %v", err)
	}
	if err := s.Restart(1); err != nil {
		t.Fatalf("Restart: %v", err)
	}
}

func TestSimNoAckBeforeSync(t *testing.T) {
	s, h := newStorageSim(t, Config{}, []Request{writeReq(1, 0, putOp("a", "1"))})
	runToStoragePhase(t, s, PhaseWALSync)
	if got := h.responseCount(); got != 0 {
		t.Fatalf("responses before sync = %d, want 0", got)
	}
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	if got := h.responseCount(); got != 1 {
		t.Fatalf("responses after sync = %d, want 1", got)
	}
	v, _ := storageView(t, s)
	if string(v.KV["a"].Value) != "1" {
		t.Fatalf("KV = %v, want a=1", v.KV)
	}
}

func TestMetadataViewMatchesViewMetadata(t *testing.T) {
	s, _ := newStorageSim(t, Config{}, []Request{writeReq(1, 0, putOp("a", "1"))})
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	full, up := storageView(t, s)
	if !up {
		t.Fatal("storage node is down")
	}
	node, _ := s.Node(1)
	meta := node.(*Node).MetadataView()
	if meta.KV != nil {
		t.Fatalf("MetadataView copied %d KV entries", len(meta.KV))
	}
	full.KV = nil
	full.PhaseCounts = nil
	full.UnknownFiles = nil
	if !reflect.DeepEqual(meta, full) {
		t.Fatalf("MetadataView differs from View metadata\nmeta=%+v\nfull=%+v", meta, full)
	}
}

func TestSimWALCrashBeforeAppend(t *testing.T) {
	s, h := newStorageSim(t, Config{}, []Request{writeReq(1, 0, putOp("a", "1"))})
	runToStoragePhase(t, s, PhaseWALAppend)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	v, up := storageView(t, s)
	if !up {
		t.Fatalf("storage node is down after restart")
	}
	if len(v.KV) != 0 {
		t.Fatalf("KV after crash-before-append = %v, want empty", v.KV)
	}
	if got := h.responseCount(); got != 0 {
		t.Fatalf("responses = %d, want 0", got)
	}
}

func TestSimWALCrashBeforeSync(t *testing.T) {
	s, h := newStorageSim(t, Config{}, []Request{writeReq(1, 0, putOp("a", "1"))})
	runToStoragePhase(t, s, PhaseWALSync)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	v, up := storageView(t, s)
	if !up || len(v.KV) != 0 {
		t.Fatalf("view up=%v KV=%v, want up with empty state", up, v.KV)
	}
	if got := h.responseCount(); got != 0 {
		t.Fatalf("responses = %d, want 0", got)
	}
}

func TestSimWALCrashDuringSync(t *testing.T) {
	s, h := newStorageSimConfigured(t, Config{}, []Request{writeReq(1, 0, putOp("a", "1"))}, func(sc *sim.Config) {
		sc.Disk.Latency = 3
	})
	runToStoragePhase(t, s, PhaseWALSync)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	v, up := storageView(t, s)
	if !up || len(v.KV) != 0 {
		t.Fatalf("view up=%v KV=%v, want up with empty state", up, v.KV)
	}
	if got := h.responseCount(); got != 0 {
		t.Fatalf("responses = %d, want 0", got)
	}
}

func TestSimWALCrashAfterAck(t *testing.T) {
	s, h := newStorageSim(t, Config{}, []Request{writeReq(1, 0, putOp("a", "1"))})
	runToClientResponses(t, s, h, 1)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	v, up := storageView(t, s)
	if !up {
		t.Fatalf("storage node is down after restart")
	}
	if string(v.KV["a"].Value) != "1" {
		t.Fatalf("acknowledged write lost: KV = %v", v.KV)
	}
	if got := h.responseCount(); got != 1 {
		t.Fatalf("responses after restart = %d, want 1", got)
	}
}

func TestSimRecoveryCrashDuringList(t *testing.T) {
	s, h := newStorageSim(t, Config{}, []Request{writeReq(1, 0, putOp("a", "1"))})
	runToClientResponses(t, s, h, 1)
	crashAndRestartStorage(t, s)
	runToStoragePhase(t, s, PhaseRecoverList)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	v, up := storageView(t, s)
	if !up || string(v.KV["a"].Value) != "1" {
		t.Fatalf("acknowledged write lost across list crash: up=%v KV=%v", up, v.KV)
	}
	if got := h.responseCount(); got != 1 {
		t.Fatalf("responses = %d, want 1", got)
	}
}

func TestSimRecoveryCrashDuringWAL(t *testing.T) {
	s, h := newStorageSim(t, Config{}, []Request{writeReq(1, 0, putOp("a", "1"))})
	runToClientResponses(t, s, h, 1)
	crashAndRestartStorage(t, s)
	runToStoragePhase(t, s, PhaseRecoverWAL)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	v, up := storageView(t, s)
	if !up || string(v.KV["a"].Value) != "1" {
		t.Fatalf("acknowledged write lost across recovery crash: up=%v KV=%v", up, v.KV)
	}
	if got := h.responseCount(); got != 1 {
		t.Fatalf("responses = %d, want 1", got)
	}
}

func TestSimStaleIOAfterRestartIgnored(t *testing.T) {
	var trace bytes.Buffer
	s, h := newStorageSimConfigured(t, Config{}, []Request{writeReq(1, 0, putOp("a", "1"))}, func(sc *sim.Config) {
		sc.Trace = &trace
	})
	runToStoragePhase(t, s, PhaseWALSync)
	crashAndRestartStorage(t, s)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	if got := h.responseCount(); got != 0 {
		t.Fatalf("responses = %d, want 0", got)
	}
	if v, _ := storageView(t, s); len(v.KV) != 0 {
		t.Fatalf("stale completion mutated state: %v", v.KV)
	}
	if !strings.Contains(trace.String(), "reason=stale") {
		t.Fatalf("trace does not record a dropped stale completion")
	}
}

func TestSimMalformedRequestGetsError(t *testing.T) {
	sc := sim.Config{
		Seed:     1,
		Scenario: "storage-test",
		Network:  sim.NetworkConfig{MinLatency: 1, MaxLatency: 1},
		Disk:     sim.DiskConfig{Latency: 1},
		MaxSteps: 1000,
		MaxTick:  1000,
	}
	s, err := sim.New(sc)
	if err != nil {
		t.Fatalf("sim.New: %v", err)
	}
	if err := s.AddNode(1, NewFactory(Config{})); err != nil {
		t.Fatal(err)
	}
	client := &rawClient{payload: []byte("not a request")}
	if err := s.AddNode(2, func(env sim.Env) sim.Node {
		client.env = env
		return client
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntilIdle(); err != nil {
		t.Fatalf("RunUntilIdle: %v", err)
	}
	if len(client.responses) != 1 || client.responses[0].Kind != ResponseError {
		t.Fatalf("responses = %+v, want one error response", client.responses)
	}
	if client.responses[0].Err == "" {
		t.Fatalf("error response has empty text")
	}
	if v, up := storageView(t, s); !up || v.Recovering {
		t.Fatalf("storage node failed after a malformed request: up=%v view=%+v", up, v)
	}
}

func TestSimSameSeedSameState(t *testing.T) {
	requests := []Request{
		writeReq(1, 1, putOp("a", "1"), putOp("b", "2")),
		getReq(2, "a"),
		writeReq(3, 2, deleteOp("a")),
	}
	run := func() (uint64, uint64) {
		s, h := newStorageSim(t, Config{}, requests)
		if err := s.RunUntilIdle(); err != nil {
			t.Fatalf("RunUntilIdle: %v", err)
		}
		if got := h.responseCount(); got != 3 {
			t.Fatalf("responses = %d, want 3", got)
		}
		return s.TraceHash(), s.StateHash()
	}
	traceA, stateA := run()
	traceB, stateB := run()
	if traceA != traceB || stateA != stateB {
		t.Fatalf("same seed diverged: trace %016x/%016x state %016x/%016x",
			traceA, traceB, stateA, stateB)
	}
}
