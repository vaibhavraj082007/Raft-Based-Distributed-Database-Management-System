package kv

import (
	"fmt"
	"testing"

	"raftkv/internal/sim"
)

type testClientNode struct {
	env       sim.Env
	id        sim.NodeID
	requests  []Request
	next      int
	current   []byte
	attempts  int
	sends     int
	pending   bool
	responses []Response
	errors    []string
	timer     sim.TimerID
	opDelay   sim.Tick
	postDelay sim.Tick
}

func (c *testClientNode) Start() {
	delay := sim.Tick(80)
	if c.opDelay > 0 {
		delay = c.opDelay
	}
	c.env.After(delay, 1)
}

func (c *testClientNode) HandleMessage(msg sim.Message) {
	if msg.Kind != KindResponse {
		return
	}
	resp, err := DecodeResponse(msg.Payload)
	if err != nil {
		c.errors = append(c.errors, err.Error())
		return
	}
	if !c.pending || resp.ClientID != c.requests[c.next].ClientID || resp.Seq != c.requests[c.next].Seq {
		return
	}
	switch resp.Status {
	case StatusNotLeader, StatusRetry:
		c.schedule(10)
		return
	case StatusOK, StatusAborted:
		c.responses = append(c.responses, resp)
		c.pending = false
		c.current = nil
		c.next++
		c.attempts = 0
		delay := c.postDelay
		if delay == 0 {
			delay = 1
		}
		c.schedule(delay)
	case StatusError:
		c.errors = append(c.errors, resp.Err)
		c.pending = false
		c.current = nil
		c.next++
		delay := c.postDelay
		if delay == 0 {
			delay = 1
		}
		c.schedule(delay)
	}
}

func (c *testClientNode) schedule(delay sim.Tick) {
	c.env.CancelTimer(c.timer)
	c.timer = c.env.After(delay, 1)
}

func (c *testClientNode) HandleTimer(ev sim.TimerEvent) {
	if ev.Tag != 1 {
		return
	}
	if c.next >= len(c.requests) {
		return
	}
	if !c.pending {
		req := c.requests[c.next]
		payload, err := EncodeRequest(req)
		if err != nil {
			c.errors = append(c.errors, err.Error())
			return
		}
		c.current = payload
		c.pending = true
		c.attempts = 0
	}
	c.attempts++
	c.sends++
	c.env.Send(1, KindRequest, c.current)
	c.schedule(25)
}

func (c *testClientNode) HandleIO(sim.IOEvent) {}

func newKVTestSim(t *testing.T, seed uint64, cfg Config, requests []Request) (*sim.Sim, *testClientNode, error) {
	t.Helper()
	return newKVTestSimWith(t, seed, cfg, requests, 1, 0)
}

func newKVTestSimWith(t *testing.T, seed uint64, cfg Config, requests []Request, diskLatency sim.Tick, opDelay sim.Tick) (*sim.Sim, *testClientNode, error) {
	t.Helper()
	s, err := sim.New(sim.Config{
		Seed:     seed,
		Scenario: "kv-test",
		Network:  sim.NetworkConfig{MinLatency: 1, MaxLatency: 1},
		Disk:     sim.DiskConfig{Latency: diskLatency},
		MaxSteps: 1_000_000,
		MaxTick:  100_000,
	})
	if err != nil {
		t.Fatalf("sim.New: %v", err)
	}
	if err := s.AddNode(1, NewFactory(cfg)); err != nil {
		t.Fatalf("AddNode kv: %v", err)
	}
	var client *testClientNode
	client = &testClientNode{id: 2, requests: requests, opDelay: opDelay}
	if err := s.AddNode(2, func(env sim.Env) sim.Node {
		client.env = env
		return client
	}); err != nil {
		t.Fatalf("AddNode client: %v", err)
	}
	if err := s.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return s, client, nil
}

func singleKVConfig() Config {
	return Config{
		ID:                         1,
		StorageFlushEntries:        4,
		StorageFlushBytes:          512,
		StorageWALSegmentBytes:     512,
		StorageCompactionThreshold: 2,
	}
}

func TestKVSingleNodePutGetDelete(t *testing.T) {
	cfg := singleKVConfig()
	cfg.TrackApplied = true
	requests := []Request{
		{Kind: RequestBatch, ClientID: 2, Seq: 1, Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("one")}}},
		{Kind: RequestGet, ClientID: 2, Seq: 2, Key: []byte("a")},
		{Kind: RequestBatch, ClientID: 2, Seq: 3, Ops: []Op{{Kind: OpDelete, Key: []byte("a")}}},
		{Kind: RequestGet, ClientID: 2, Seq: 4, Key: []byte("a")},
	}
	s, client, err := newKVTestSim(t, 1, cfg, requests)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(500); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(client.errors) != 0 {
		t.Fatalf("client errors: %v", client.errors)
	}
	if len(client.responses) != 4 {
		t.Fatalf("responses = %d, want 4", len(client.responses))
	}
	if !client.responses[1].Found || string(client.responses[1].Value) != "one" {
		t.Fatalf("get before delete = %+v", client.responses[1])
	}
	if client.responses[3].Found {
		t.Fatalf("get after delete = %+v", client.responses[3])
	}
	node, ok := s.Node(1)
	if !ok {
		t.Fatal("KV node is down")
	}
	n := node.(*Node)
	view := n.View()
	if !view.GenesisDone || view.DurableIndex == 0 || view.StorageApplied != view.DurableIndex {
		t.Fatalf("view = %+v", view)
	}
}

func TestKVCodecRoundTrip(t *testing.T) {
	req := Request{
		Kind:     RequestBatch,
		ClientID: 7,
		Seq:      99,
		Conditions: []Condition{
			{Key: []byte("a"), Found: true, Value: []byte("")},
			{Key: []byte("b"), Found: false},
		},
		Ops: []Op{
			{Kind: OpPut, Key: []byte("a"), Value: []byte("next")},
			{Kind: OpDelete, Key: []byte("b")},
		},
	}
	payload, err := EncodeRequest(req)
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	got, err := DecodeRequest(payload)
	if err != nil {
		t.Fatalf("DecodeRequest: %v", err)
	}
	if got.ClientID != req.ClientID || got.Seq != req.Seq || got.Kind != req.Kind ||
		len(got.Conditions) != 2 || len(got.Ops) != 2 {
		t.Fatalf("round trip = %+v", got)
	}
	resp := Response{
		Kind: RequestGet, Status: StatusOK, ClientID: 7, Seq: 100,
		Term: 3, LeaderID: 1, AppliedIndex: 12, Found: true, Value: []byte("v"),
	}
	rpayload, err := EncodeResponse(resp)
	if err != nil {
		t.Fatalf("EncodeResponse: %v", err)
	}
	rgot, err := DecodeResponse(rpayload)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	if rgot.Status != resp.Status || rgot.Seq != resp.Seq || rgot.Value == nil ||
		string(rgot.Value) != "v" || rgot.AppliedIndex != 12 {
		t.Fatalf("response round trip = %+v", rgot)
	}
}

func TestKVCodecRejectsMalformed(t *testing.T) {
	good, err := EncodeRequest(Request{Kind: RequestGet, ClientID: 2, Seq: 1, Key: []byte("k")})
	if err != nil {
		t.Fatal(err)
	}
	cases := [][]byte{
		nil,
		good[:len(good)-1],
		append(append([]byte(nil), good...), 0),
	}
	badCRC := append([]byte(nil), good...)
	badCRC[5] ^= 0xff
	cases = append(cases, badCRC)
	badMagic := append([]byte(nil), good...)
	badMagic[0] = 'X'
	cases = append(cases, badMagic)
	for i, payload := range cases {
		if _, err := DecodeRequest(payload); err == nil {
			t.Fatalf("case %d: malformed command accepted", i)
		}
	}
}

func TestKVBatchConditions(t *testing.T) {
	cfg := singleKVConfig()
	requests := []Request{
		{Kind: RequestBatch, ClientID: 2, Seq: 1, Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("1")}}},
		{Kind: RequestBatch, ClientID: 2, Seq: 2,
			Conditions: []Condition{{Key: []byte("a"), Found: true, Value: []byte("1")}},
			Ops:        []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("2")}}},
		{Kind: RequestBatch, ClientID: 2, Seq: 3,
			Conditions: []Condition{{Key: []byte("a"), Found: true, Value: []byte("1")}},
			Ops:        []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("3")}}},
		{Kind: RequestGet, ClientID: 2, Seq: 4, Key: []byte("a")},
	}
	s, client, err := newKVTestSim(t, 2, cfg, requests)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(500); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(client.responses) != 4 {
		t.Fatalf("responses = %d", len(client.responses))
	}
	if client.responses[1].Status != StatusOK || client.responses[2].Status != StatusAborted {
		t.Fatalf("CAS statuses = %s/%s", client.responses[1].Status, client.responses[2].Status)
	}
	if string(client.responses[3].Value) != "2" {
		t.Fatalf("final value = %q, want 2", client.responses[3].Value)
	}
}

func TestKVDedupFirstAndDuplicate(t *testing.T) {
	cfg := singleKVConfig()
	cfg.TrackApplied = true
	put := Request{Kind: RequestBatch, ClientID: 2, Seq: 7,
		Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("x")}}}
	requests := []Request{put, put}
	s, client, err := newKVTestSim(t, 3, cfg, requests)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntil(500); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(client.responses) != 2 {
		t.Fatalf("responses = %d", len(client.responses))
	}
	node, _ := s.Node(1)
	n := node.(*Node)
	if len(n.appliedLog) != 2 {
		t.Fatalf("applied log = %d entries, want 2", len(n.appliedLog))
	}
	if n.appliedLog[0].Duplicate || !n.appliedLog[1].Duplicate {
		t.Fatalf("duplicate flags = %t/%t, want false/true",
			n.appliedLog[0].Duplicate, n.appliedLog[1].Duplicate)
	}
	if string(n.View().UserKV["a"]) != "x" {
		t.Fatalf("final value = %q", n.View().UserKV["a"])
	}
}

func TestKVDedupConflictingFingerprint(t *testing.T) {
	cfg := singleKVConfig()
	requests := []Request{
		{Kind: RequestBatch, ClientID: 2, Seq: 7, Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("x")}}},
		{Kind: RequestBatch, ClientID: 2, Seq: 7, Ops: []Op{{Kind: OpPut, Key: []byte("a"), Value: []byte("y")}}},
	}
	s, _, err := newKVTestSim(t, 4, cfg, requests)
	if err != nil {
		t.Fatal(err)
	}
	err = s.RunUntil(500)
	if err == nil {
		t.Fatal("conflicting fingerprint did not fail the run")
	}
	if !contains(err.Error(), "dedup fingerprint conflict") {
		t.Fatalf("failure = %v", err)
	}
}

func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

var _ = fmt.Sprintf
