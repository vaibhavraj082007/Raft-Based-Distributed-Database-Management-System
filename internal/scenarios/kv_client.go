package scenarios

import (
	"fmt"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

const (
	kvTagNewOp = uint64(1)
	kvTagRetry = uint64(2)
)

type kvPending struct {
	seq      uint64
	call     sim.Tick
	payload  []byte
	req      kv.Request
	attempts int
	timer    sim.TimerID
}

// kvClient is one deterministic scenario client. It keeps at most one logical
// operation outstanding; retries resend the identical payload and sequence.
type kvClient struct {
	env      sim.Env
	id       sim.NodeID
	index    int
	keys     []string
	servers  []sim.NodeID
	stop     sim.Tick
	history  *HistoryRecorder
	progress *KVProgress

	leader sim.NodeID
	term   uint64
	seq    uint64

	pending   *kvPending
	nextTimer sim.TimerID
	err       error
}

func (c *kvClient) Start() {
	c.scheduleNewOp(sim.Tick(c.env.IntRange(5, 15)))
}

func (c *kvClient) HandleIO(sim.IOEvent) {}

func (c *kvClient) HandleTimer(ev sim.TimerEvent) {
	switch ev.Tag {
	case kvTagNewOp:
		if ev.ID != c.nextTimer || c.pending != nil {
			return
		}
		if c.env.Now() >= c.stop {
			return
		}
		c.startOp()
	case kvTagRetry:
		if c.pending == nil || ev.ID != c.pending.timer {
			return
		}
		c.pending.attempts++
		c.progress.retries++
		c.sendPending()
		c.scheduleTimeout()
	}
}

func (c *kvClient) HandleMessage(msg sim.Message) {
	if msg.Kind != kv.KindResponse {
		return
	}
	resp, err := kv.DecodeResponse(msg.Payload)
	if err != nil {
		c.fail(fmt.Errorf("client %d bad response: %w", c.id, err))
		return
	}
	if c.pending == nil || resp.ClientID != c.id || resp.Seq != c.pending.seq {
		return
	}
	if resp.Term > c.term {
		c.term = resp.Term
		c.leader = 0
	}
	if resp.Term == c.term && resp.LeaderID != 0 {
		c.leader = resp.LeaderID
	}

	switch resp.Status {
	case kv.StatusNotLeader:
		c.progress.notLeader++
		c.retryAfter(sim.Tick(c.env.IntRange(10, 20)))
	case kv.StatusRetry:
		c.progress.retryResponses++
		c.retryAfter(sim.Tick(c.env.IntRange(10, 20)))
	case kv.StatusOK, kv.StatusAborted:
		if resp.Status == kv.StatusAborted {
			c.progress.casAborts++
		}
		c.env.CancelTimer(c.pending.timer)
		c.history.Record(HistoryRecord{
			ClientID: c.id,
			Call:     c.pending.call,
			Return:   c.env.Now(),
			Request:  c.pending.req,
			Response: resp,
		})
		c.progress.completed++
		c.pending = nil
		c.scheduleNewOp(sim.Tick(c.env.IntRange(8, 20)))
	case kv.StatusError:
		c.fail(fmt.Errorf("client %d operation %d failed: %s", c.id, c.pending.seq, resp.Err))
		c.env.CancelTimer(c.pending.timer)
		c.pending = nil
	}
}

func (c *kvClient) fail(err error) {
	if c.err == nil {
		c.err = err
	}
	c.progress.fail(err)
}

func (c *kvClient) startOp() {
	req := c.buildRequest()
	c.seq++
	req.Seq = c.seq
	payload, err := kv.EncodeRequest(req)
	if err != nil {
		c.fail(fmt.Errorf("client %d encoding operation: %w", c.id, err))
		return
	}
	c.pending = &kvPending{
		seq:      c.seq,
		call:     c.env.Now(),
		payload:  payload,
		req:      req,
		attempts: 1,
	}
	switch req.Kind {
	case kv.RequestGet:
		c.progress.reads++
	case kv.RequestBatch:
		switch {
		case len(req.Ops) > 1:
			c.progress.multiOps++
		case req.Ops[0].Kind == kv.OpDelete:
			c.progress.deletes++
		default:
			c.progress.writes++
		}
	}
	c.sendPending()
	c.scheduleTimeout()
}

func (c *kvClient) scheduleNewOp(delay sim.Tick) {
	c.nextTimer = c.env.After(delay, kvTagNewOp)
}

func (c *kvClient) scheduleTimeout() {
	c.env.CancelTimer(c.pending.timer)
	c.pending.timer = c.env.After(sim.Tick(c.env.IntRange(20, 40)), kvTagRetry)
}

func (c *kvClient) retryAfter(delay sim.Tick) {
	c.env.CancelTimer(c.pending.timer)
	c.pending.attempts++
	c.progress.retries++
	c.pending.timer = c.env.After(delay, kvTagRetry)
}

func (c *kvClient) sendPending() {
	target := c.leader
	if target == 0 || c.env.Intn(4) == 0 {
		target = c.servers[c.env.IntRange(0, len(c.servers)-1)]
	}
	c.progress.sent++
	c.env.Send(target, kv.KindRequest, c.pending.payload)
}

func (c *kvClient) buildRequest() kv.Request {
	seqPlaceholder := c.seq + 1
	req := kv.Request{Kind: kv.RequestGet, ClientID: c.id, Seq: seqPlaceholder}
	choice := c.env.Intn(100)
	key := func() string { return c.keys[c.env.IntRange(0, len(c.keys)-1)] }
	switch {
	case choice < 40:
		req.Kind = kv.RequestBatch
		req.Ops = []kv.Op{{Kind: kv.OpPut, Key: []byte(key()), Value: c.randomValue()}}
	case choice < 65:
		req.Kind = kv.RequestGet
		req.Key = []byte(key())
	case choice < 85:
		req.Kind = kv.RequestBatch
		req.Ops = []kv.Op{{Kind: kv.OpDelete, Key: []byte(key())}}
	default:
		req.Kind = kv.RequestBatch
		first := c.env.IntRange(0, len(c.keys)-1)
		second := (first + 1 + c.env.IntRange(0, len(c.keys)-2)) % len(c.keys)
		k0 := []byte(c.keys[first])
		k1 := []byte(c.keys[second])
		req.Conditions = []kv.Condition{{Key: k0, Found: false}}
		req.Ops = []kv.Op{
			{Kind: kv.OpPut, Key: k0, Value: c.randomValue()},
			{Kind: kv.OpPut, Key: k1, Value: c.randomValue()},
		}
	}
	return req
}

func (c *kvClient) randomValue() []byte {
	n := c.env.IntRange(4, 24)
	out := make([]byte, n)
	for i := range out {
		out[i] = byte('a' + c.env.Intn(26))
	}
	return out
}

func (c *kvClient) Snapshot() []byte {
	pending := uint64(0)
	seq := uint64(0)
	if c.pending != nil {
		pending = 1
		seq = c.pending.seq
	}
	return []byte(fmt.Sprintf("kvclient id=%d index=%d seq=%d pending=%d pending-seq=%d leader=%d term=%d completed=%d err=%v",
		c.id, c.index, c.seq, pending, seq, c.leader, c.term, c.progress.completed, c.err))
}
