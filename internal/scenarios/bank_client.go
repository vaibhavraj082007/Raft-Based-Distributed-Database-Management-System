package scenarios

import (
	"fmt"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

type bankPhase uint8

const (
	bankIdle bankPhase = iota
	bankReadFrom
	bankReadTo
	bankSubmit
)

// bankClient runs the optimistic-CAS transfer protocol. It issues one logical
// KV operation at a time and retries the identical payload until a definitive
// response arrives.
type bankClient struct {
	env      sim.Env
	id       sim.NodeID
	index    int
	accounts []string
	servers  []sim.NodeID
	stop     sim.Tick
	history  *HistoryRecorder
	progress *BankProgress
	ledger   *TransferRecorder

	leader sim.NodeID
	term   uint64
	seq    uint64

	phase     bankPhase
	attempt   int
	from      int
	to        int
	amount    uint64
	fromBal   uint64
	toBal     uint64
	ledgerKey string

	pending   *kvPending
	nextTimer sim.TimerID
	err       error
}

func (c *bankClient) Start() {
	c.phase = bankIdle
	c.scheduleNewOp(sim.Tick(c.env.IntRange(5, 15)))
}

func (c *bankClient) HandleIO(sim.IOEvent) {}

func (c *bankClient) HandleTimer(ev sim.TimerEvent) {
	switch ev.Tag {
	case kvTagNewOp:
		if ev.ID != c.nextTimer || c.pending != nil {
			return
		}
		if c.env.Now() >= c.stop {
			return
		}
		if c.phase == bankIdle {
			c.beginTransfer()
		}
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

func (c *bankClient) HandleMessage(msg sim.Message) {
	if msg.Kind != kv.KindResponse {
		return
	}
	resp, err := kv.DecodeResponse(msg.Payload)
	if err != nil {
		c.fail(fmt.Errorf("bank client %d bad response: %w", c.id, err))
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
		c.env.CancelTimer(c.pending.timer)
		c.history.Record(HistoryRecord{
			ClientID: c.id,
			Call:     c.pending.call,
			Return:   c.env.Now(),
			Request:  c.pending.req,
			Response: resp,
		})
		c.progress.completed++
		req := c.pending.req
		c.pending = nil
		c.onResult(req, resp)
	case kv.StatusError:
		c.fail(fmt.Errorf("bank client %d operation %d failed: %s", c.id, c.pending.seq, resp.Err))
		c.env.CancelTimer(c.pending.timer)
		c.pending = nil
	}
}

func (c *bankClient) fail(err error) {
	if c.err == nil {
		c.err = err
	}
	c.progress.fail(err)
}

func (c *bankClient) onResult(req kv.Request, resp kv.Response) {
	if resp.Status == kv.StatusAborted {
		if req.Kind != kv.RequestBatch {
			c.fail(fmt.Errorf("bank client %d get aborted", c.id))
			return
		}
		c.progress.casAborts++
		c.attempt++
		if c.attempt <= 8 && c.env.Now() < c.stop {
			c.phase = bankReadFrom
			c.issueFromRead()
			return
		}
		c.finishTransfer(sim.Tick(c.env.IntRange(8, 20)))
		return
	}
	switch c.phase {
	case bankReadFrom:
		if req.Kind != kv.RequestGet || !resp.Found {
			c.fail(fmt.Errorf("bank client %d from-read missing account %s", c.id, req.Key))
			return
		}
		balance, ok := decodeBalance(resp.Value)
		if !ok {
			c.fail(fmt.Errorf("bank client %d from-balance is %d bytes", c.id, len(resp.Value)))
			return
		}
		if balance < c.amount {
			c.progress.insufficient++
			c.finishTransfer(sim.Tick(c.env.IntRange(8, 20)))
			return
		}
		c.fromBal = balance
		if c.env.Now() >= c.stop {
			c.finishTransfer(sim.Tick(c.env.IntRange(8, 20)))
			return
		}
		c.phase = bankReadTo
		c.issueToRead()
	case bankReadTo:
		if req.Kind != kv.RequestGet || !resp.Found {
			c.fail(fmt.Errorf("bank client %d to-read missing account %s", c.id, req.Key))
			return
		}
		balance, ok := decodeBalance(resp.Value)
		if !ok {
			c.fail(fmt.Errorf("bank client %d to-balance is %d bytes", c.id, len(resp.Value)))
			return
		}
		c.toBal = balance
		if c.env.Now() >= c.stop {
			c.finishTransfer(sim.Tick(c.env.IntRange(8, 20)))
			return
		}
		c.phase = bankSubmit
		c.issueTransfer()
	case bankSubmit:
		if req.Kind != kv.RequestBatch || resp.Status != kv.StatusOK {
			c.fail(fmt.Errorf("bank client %d unexpected transfer result %+v", c.id, resp))
			return
		}
		c.progress.transfers++
		c.ledger.Record(TransferSuccess{
			ClientID:  c.id,
			Seq:       req.Seq,
			From:      uint16(c.from),
			To:        uint16(c.to),
			Amount:    c.amount,
			LedgerKey: c.ledgerKey,
		})
		c.finishTransfer(sim.Tick(c.env.IntRange(8, 20)))
	default:
		c.fail(fmt.Errorf("bank client %d result in phase %d", c.id, c.phase))
	}
}

func (c *bankClient) beginTransfer() {
	c.attempt = 0
	c.phase = bankReadFrom
	c.chooseTransfer()
	c.issueFromRead()
}

func (c *bankClient) chooseTransfer() {
	c.attempt++
	// Half of the pairs come from a ten-account hot set to force CAS
	// contention.
	if c.env.Intn(2) == 0 && len(c.accounts) >= 10 {
		c.from = c.env.IntRange(0, 9)
		c.to = (c.from + 1 + c.env.IntRange(0, 8)) % 10
	} else {
		c.from = c.env.IntRange(0, len(c.accounts)-1)
		c.to = (c.from + 1 + c.env.IntRange(0, len(c.accounts)-2)) % len(c.accounts)
	}
	if c.env.Intn(10) == 0 {
		c.amount = uint64(c.env.IntRange(500, 1500))
	} else {
		c.amount = uint64(c.env.IntRange(1, 250))
	}
}

func (c *bankClient) issueFromRead() {
	c.issue(kv.Request{Kind: kv.RequestGet, Key: []byte(c.accounts[c.from])})
}

func (c *bankClient) issueToRead() {
	c.issue(kv.Request{Kind: kv.RequestGet, Key: []byte(c.accounts[c.to])})
}

func (c *bankClient) issueTransfer() {
	fromKey := []byte(c.accounts[c.from])
	toKey := []byte(c.accounts[c.to])
	seq := c.seq + 1
	c.ledgerKey = ledgerKey(c.id, seq)
	record := encodeTransferRecord(uint16(c.from), uint16(c.to), c.amount, c.id, seq)
	req := kv.Request{
		Kind: kv.RequestBatch,
		Conditions: []kv.Condition{
			{Key: fromKey, Found: true, Value: encodeBalance(c.fromBal)},
			{Key: toKey, Found: true, Value: encodeBalance(c.toBal)},
			{Key: []byte(c.ledgerKey), Found: false},
		},
		Ops: []kv.Op{
			{Kind: kv.OpPut, Key: fromKey, Value: encodeBalance(c.fromBal - c.amount)},
			{Kind: kv.OpPut, Key: toKey, Value: encodeBalance(c.toBal + c.amount)},
			{Kind: kv.OpPut, Key: []byte(c.ledgerKey), Value: record},
		},
	}
	c.issue(req)
}

func (c *bankClient) issue(req kv.Request) {
	c.seq++
	req.Seq = c.seq
	req.ClientID = c.id
	payload, err := kv.EncodeRequest(req)
	if err != nil {
		c.fail(fmt.Errorf("bank client %d encoding operation: %w", c.id, err))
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
		c.progress.writes++
	}
	c.sendPending()
	c.scheduleTimeout()
}

func (c *bankClient) scheduleNewOp(delay sim.Tick) {
	c.nextTimer = c.env.After(delay, kvTagNewOp)
}

func (c *bankClient) scheduleTimeout() {
	c.env.CancelTimer(c.pending.timer)
	c.pending.timer = c.env.After(sim.Tick(c.env.IntRange(20, 40)), kvTagRetry)
}

func (c *bankClient) retryAfter(delay sim.Tick) {
	c.env.CancelTimer(c.pending.timer)
	c.pending.attempts++
	c.progress.retries++
	c.pending.timer = c.env.After(delay, kvTagRetry)
}

func (c *bankClient) sendPending() {
	target := c.leader
	if target == 0 || c.env.Intn(4) == 0 {
		target = c.servers[c.env.IntRange(0, len(c.servers)-1)]
	}
	c.progress.sent++
	c.env.Send(target, kv.KindRequest, c.pending.payload)
}

func (c *bankClient) finishTransfer(delay sim.Tick) {
	c.phase = bankIdle
	c.attempt = 0
	c.scheduleNewOp(delay)
}

func (c *bankClient) Snapshot() []byte {
	pending := uint64(0)
	seq := uint64(0)
	if c.pending != nil {
		pending = 1
		seq = c.pending.seq
	}
	return []byte(fmt.Sprintf("bankclient id=%d index=%d seq=%d phase=%d attempt=%d pending=%d pending-seq=%d leader=%d term=%d completed=%d err=%v",
		c.id, c.index, c.seq, c.phase, c.attempt, pending, seq, c.leader, c.term, c.progress.completed, c.err))
}
