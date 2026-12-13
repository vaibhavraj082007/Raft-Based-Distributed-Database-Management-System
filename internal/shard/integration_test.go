package shard

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

const (
	directClientStartTag = uint64(1)
	directClientRetryTag = uint64(2)
)

type directClientOp struct {
	shard ShardID
	req   kv.Request
}

type directPending struct {
	op       directClientOp
	seq      uint64
	payload  []byte
	attempts int
	hint     sim.NodeID
	timer    sim.TimerID
}

type directTestClient struct {
	env       sim.Env
	id        sim.NodeID
	router    *Router
	ops       []directClientOp
	next      int
	pending   *directPending
	timer     sim.TimerID
	responses []kv.Response
	err       error
}

func (c *directTestClient) Start() {
	c.timer = c.env.After(5, directClientStartTag)
}

func (c *directTestClient) HandleIO(sim.IOEvent) {}

func (c *directTestClient) HandleTimer(ev sim.TimerEvent) {
	switch ev.Tag {
	case directClientStartTag:
		if ev.ID != c.timer || c.pending != nil || c.next >= len(c.ops) {
			return
		}
		c.startOp()
	case directClientRetryTag:
		if c.pending == nil || ev.ID != c.pending.timer {
			return
		}
		c.sendPending()
		c.scheduleRetry(50)
	}
}

func (c *directTestClient) HandleMessage(msg sim.Message) {
	if msg.Kind != kv.KindResponse || c.pending == nil || c.err != nil {
		return
	}
	resp, err := kv.DecodeResponse(msg.Payload)
	if err != nil {
		c.fail(fmt.Errorf("client %d decode response: %w", c.id, err))
		return
	}
	if resp.ClientID != c.id || resp.Seq != c.pending.seq {
		return
	}
	switch resp.Status {
	case kv.StatusNotLeader:
		c.setLeaderHint(resp.LeaderID)
		c.scheduleRetry(5)
	case kv.StatusRetry:
		c.scheduleRetry(10)
	case kv.StatusOK, kv.StatusAborted:
		c.env.CancelTimer(c.pending.timer)
		c.responses = append(c.responses, resp)
		c.pending = nil
		c.next++
		c.timer = c.env.After(5, directClientStartTag)
	case kv.StatusError:
		c.fail(fmt.Errorf("client %d operation %d failed: %s", c.id, c.pending.seq, resp.Err))
	}
}

func (c *directTestClient) startOp() {
	op := c.ops[c.next]
	req := op.req
	req.ClientID = c.id
	req.Seq = uint64(c.next + 1)
	payload, err := kv.EncodeRequest(req)
	if err != nil {
		c.fail(fmt.Errorf("client %d encode operation %d: %w", c.id, req.Seq, err))
		return
	}
	c.pending = &directPending{op: op, seq: req.Seq, payload: payload}
	c.sendPending()
	c.scheduleRetry(50)
}

func (c *directTestClient) sendPending() {
	if c.pending == nil {
		return
	}
	ids := c.router.NodeIDs(c.pending.op.shard)
	if len(ids) == 0 {
		c.fail(fmt.Errorf("client %d has no servers for shard %d", c.id, c.pending.op.shard))
		return
	}
	target := c.pending.hint
	if !containsID(ids, target) {
		target = ids[c.pending.attempts%len(ids)]
	}
	c.pending.attempts++
	c.env.Send(target, kv.KindRequest, c.pending.payload)
}

func (c *directTestClient) scheduleRetry(delay sim.Tick) {
	if c.pending == nil {
		return
	}
	c.env.CancelTimer(c.pending.timer)
	c.pending.timer = c.env.After(delay, directClientRetryTag)
}

func (c *directTestClient) setLeaderHint(id sim.NodeID) {
	if id == 0 || containsID(c.router.NodeIDs(c.pending.op.shard), id) {
		c.pending.hint = id
	}
}

func (c *directTestClient) fail(err error) {
	if c.err == nil {
		c.err = err
	}
	if c.pending != nil {
		c.env.CancelTimer(c.pending.timer)
		c.pending = nil
	}
}

func containsID(ids []sim.NodeID, id sim.NodeID) bool {
	for _, candidate := range ids {
		if candidate == id {
			return true
		}
	}
	return false
}

func TestDirectOperationsOnTwoShards(t *testing.T) {
	router, err := NewRouter(2)
	if err != nil {
		t.Fatal(err)
	}
	state := bankInitialState(100)
	genesis, err := Genesis(router, state)
	if err != nil {
		t.Fatalf("Genesis: %v", err)
	}
	s, err := sim.New(sim.Config{
		Seed:     42,
		Scenario: "shard-direct-integration",
		Network:  sim.NetworkConfig{MinLatency: 1, MaxLatency: 2},
		Disk:     sim.DiskConfig{Latency: 1},
		MaxSteps: 2_000_000,
		MaxTick:  5000,
	})
	if err != nil {
		t.Fatalf("sim.New: %v", err)
	}
	for shard := 0; shard < router.ShardCount(); shard++ {
		ids := router.NodeIDs(ShardID(shard))
		for _, id := range ids {
			cfg := kv.Config{
				ID:                         id,
				Peers:                      otherIDs(ids, id),
				HeartbeatInterval:          2,
				ElectionTimeoutMin:         6,
				ElectionTimeoutMax:         12,
				MaxAppendEntries:           64,
				StorageFlushEntries:        8,
				StorageFlushBytes:          1024,
				StorageWALSegmentBytes:     2048,
				StorageCompactionThreshold: 3,
				InitialState:               genesis[shard],
			}
			if err := s.AddNode(id, kv.NewFactory(cfg)); err != nil {
				t.Fatalf("AddNode(%d): %v", id, err)
			}
		}
	}

	from, to, shard := sameShardAccounts(t, router)
	fromKey, toKey := []byte(from), []byte(to)
	codec := testCodec{}
	ledger := ledgerKey(shard, 21, 1)
	_, firstTransfer, ok, err := PlanTransfer(router, codec, fromKey, toKey, 1000, 1000, 100, ledger, []byte("first"))
	if err != nil || !ok {
		t.Fatalf("PlanTransfer(first) = ok %v err %v", ok, err)
	}
	_, staleTransfer, ok, err := PlanTransfer(router, codec, fromKey, toKey, 1000, 1000, 100, ledger, []byte("first"))
	if err != nil || !ok {
		t.Fatalf("PlanTransfer(stale) = ok %v err %v", ok, err)
	}

	getFromShard, getFrom, err := PlanGet(router, fromKey)
	if err != nil {
		t.Fatal(err)
	}
	getToShard, getTo, err := PlanGet(router, toKey)
	if err != nil {
		t.Fatal(err)
	}
	note := []byte("note/0/hello")
	noteShard, putNote, err := PlanPut(router, note, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	_, getNote, err := PlanGet(router, note)
	if err != nil {
		t.Fatal(err)
	}
	_, deleteNote, err := PlanDelete(router, note)
	if err != nil {
		t.Fatal(err)
	}

	ops := []directClientOp{
		{shard: getFromShard, req: getFrom},
		{shard: getToShard, req: getTo},
		{shard: shard, req: firstTransfer},
		{shard: getFromShard, req: getFrom},
		{shard: getToShard, req: getTo},
		{shard: shard, req: staleTransfer},
		{shard: getFromShard, req: getFrom},
		{shard: getToShard, req: getTo},
		{shard: noteShard, req: putNote},
		{shard: noteShard, req: getNote},
		{shard: noteShard, req: deleteNote},
		{shard: noteShard, req: getNote},
	}
	client := &directTestClient{id: 21, router: router, ops: ops}
	if err := s.AddNode(client.id, func(env sim.Env) sim.Node {
		client.env = env
		return client
	}); err != nil {
		t.Fatalf("AddNode(client): %v", err)
	}
	if err := s.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := s.RunUntil(2000); err != nil {
		t.Fatalf("RunUntil: %v", err)
	}
	if client.err != nil {
		t.Fatalf("client: %v", client.err)
	}
	if client.pending != nil || client.next != len(ops) {
		t.Fatalf("client completed %d/%d operations", client.next, len(ops))
	}

	wantBalance := func(balance uint64) []byte {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], balance)
		return buf[:]
	}
	check := func(index int, status kv.Status, found bool, value []byte) {
		t.Helper()
		resp := client.responses[index]
		if resp.Status != status || resp.Found != found || !bytes.Equal(resp.Value, value) {
			t.Fatalf("response %d = status %s found %v value %x, want status %s found %v value %x",
				index, resp.Status, resp.Found, resp.Value, status, found, value)
		}
	}
	check(0, kv.StatusOK, true, wantBalance(1000))
	check(1, kv.StatusOK, true, wantBalance(1000))
	check(2, kv.StatusOK, false, nil)
	check(3, kv.StatusOK, true, wantBalance(900))
	check(4, kv.StatusOK, true, wantBalance(1100))
	check(5, kv.StatusAborted, false, nil)
	check(6, kv.StatusOK, true, wantBalance(900))
	check(7, kv.StatusOK, true, wantBalance(1100))
	check(8, kv.StatusOK, false, nil)
	check(9, kv.StatusOK, true, []byte("hello"))
	check(10, kv.StatusOK, false, nil)
	check(11, kv.StatusOK, false, nil)
}

func bankInitialState(accounts int) map[string][]byte {
	var value [8]byte
	binary.BigEndian.PutUint64(value[:], 1000)
	state := make(map[string][]byte, accounts)
	for i := 0; i < accounts; i++ {
		state[fmt.Sprintf("acct/%03d", i)] = append([]byte(nil), value[:]...)
	}
	return state
}

func otherIDs(ids []sim.NodeID, id sim.NodeID) []sim.NodeID {
	out := make([]sim.NodeID, 0, len(ids)-1)
	for _, candidate := range ids {
		if candidate != id {
			out = append(out, candidate)
		}
	}
	return out
}
