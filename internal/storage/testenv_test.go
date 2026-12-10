package storage

import (
	"fmt"
	"sort"
	"strings"
	"testing"

	"raftkv/internal/sim"
)

type testIOOp struct {
	op   string
	tag  uint64
	name string
	off  int64
	n    int64
	data []byte
}

type testMessage struct {
	from    sim.NodeID
	to      sim.NodeID
	kind    string
	payload []byte
}

// testEnv is a deterministic sim.Env with a manually driven disk. Append and
// Replace change only visible bytes, Sync promotes all visible bytes, and
// crash reverts visible state to the durable state, matching the simulator.
type testEnv struct {
	id sim.NodeID

	visible map[string][]byte
	durable map[string][]byte

	issued []testIOOp
	sent   []testMessage
}

func newTestEnv(id sim.NodeID) *testEnv {
	return &testEnv{
		id:      id,
		visible: make(map[string][]byte),
		durable: make(map[string][]byte),
	}
}

func (e *testEnv) ID() sim.NodeID { return e.id }
func (e *testEnv) Now() sim.Tick  { return 0 }

func (e *testEnv) Send(to sim.NodeID, kind string, payload []byte) {
	e.sent = append(e.sent, testMessage{
		from:    e.id,
		to:      to,
		kind:    kind,
		payload: cloneValue(payload),
	})
}

func (e *testEnv) After(sim.Tick, uint64) sim.TimerID {
	panic("testEnv: timers are not used by the storage node")
}

func (e *testEnv) CancelTimer(sim.TimerID) {}

func (e *testEnv) Uint64() uint64 { return 0 }

func (e *testEnv) Intn(int) int {
	panic("testEnv: randomness is not used by the storage node")
}

func (e *testEnv) IntRange(int, int) int {
	panic("testEnv: randomness is not used by the storage node")
}

func (e *testEnv) Int64Range(int64, int64) int64 {
	panic("testEnv: randomness is not used by the storage node")
}

func (e *testEnv) Chance(int) bool { return false }

func (e *testEnv) Read(tag uint64, name string, off, n int64) {
	e.issued = append(e.issued, testIOOp{op: sim.IORead, tag: tag, name: name, off: off, n: n})
}

func (e *testEnv) Append(tag uint64, name string, data []byte) {
	e.issued = append(e.issued, testIOOp{op: sim.IOAppend, tag: tag, name: name, data: cloneValue(data)})
}

func (e *testEnv) Replace(tag uint64, name string, data []byte) {
	e.issued = append(e.issued, testIOOp{op: sim.IOReplace, tag: tag, name: name, data: cloneValue(data)})
}

func (e *testEnv) Sync(tag uint64) {
	e.issued = append(e.issued, testIOOp{op: sim.IOSync, tag: tag})
}

func (e *testEnv) SyncFile(tag uint64, name string) {
	if name == "" {
		panic("testEnv: SyncFile requires a file name")
	}
	e.issued = append(e.issued, testIOOp{op: sim.IOSync, tag: tag, name: name})
}

func (e *testEnv) List(tag uint64) {
	e.issued = append(e.issued, testIOOp{op: sim.IOList, tag: tag})
}

func (e *testEnv) pending() int { return len(e.issued) }

// completeNext delivers the oldest issued operation to the node. Disk
// mutation happens at completion time, like the simulator.
func (e *testEnv) completeNext(t *testing.T, n *Node) testIOOp {
	t.Helper()
	if len(e.issued) == 0 {
		t.Fatalf("no issued I/O to complete")
	}
	op := e.issued[0]
	e.issued = e.issued[1:]

	var data []byte
	switch op.op {
	case sim.IORead:
		f := e.visible[op.name]
		start := int(op.off)
		if start < 0 {
			start = 0
		}
		if start > len(f) {
			start = len(f)
		}
		end := start + int(op.n)
		if end > len(f) {
			end = len(f)
		}
		data = cloneValue(f[start:end])
	case sim.IOAppend:
		e.visible[op.name] = append(e.visible[op.name], op.data...)
	case sim.IOReplace:
		e.visible[op.name] = cloneValue(op.data)
	case sim.IOSync:
		if op.name == "" {
			for name, b := range e.visible {
				e.durable[name] = cloneValue(b)
			}
		} else if b, ok := e.visible[op.name]; ok {
			e.durable[op.name] = cloneValue(b)
		}
	case sim.IOList:
		names := make([]string, 0, len(e.visible))
		for name := range e.visible {
			names = append(names, name)
		}
		sort.Strings(names)
		var b strings.Builder
		for _, name := range names {
			fmt.Fprintf(&b, "%s\t%d\n", name, len(e.visible[name]))
		}
		data = []byte(b.String())
	default:
		t.Fatalf("testEnv: unknown operation %q", op.op)
	}

	n.HandleIO(sim.IOEvent{Tag: op.tag, Op: op.op, Data: data})
	return op
}

func (e *testEnv) completeAll(t *testing.T, n *Node) {
	t.Helper()
	for i := 0; e.pending() > 0; i++ {
		if i > 10000 {
			t.Fatalf("testEnv: I/O did not settle")
		}
		e.completeNext(t, n)
	}
}

// completeUntilPhase delivers I/O until the node is waiting in phase p. The
// operation that would leave p is left pending, so a test can crash exactly at
// that boundary.
func (e *testEnv) completeUntilPhase(t *testing.T, n *Node, p Phase) {
	t.Helper()
	for i := 0; i < 10000; i++ {
		if n.View().Phase == p {
			return
		}
		if e.pending() == 0 {
			t.Fatalf("testEnv: phase %s not reached; node is %s", p, n.View().Phase)
		}
		e.completeNext(t, n)
	}
	t.Fatalf("testEnv: phase %s not reached", p)
}

func lastResponse(t *testing.T, env *testEnv) Response {
	t.Helper()
	if len(env.sent) == 0 {
		t.Fatalf("no responses sent")
	}
	msg := env.sent[len(env.sent)-1]
	if msg.kind != KindResponse {
		t.Fatalf("message kind %q, want %q", msg.kind, KindResponse)
	}
	resp, err := DecodeResponse(msg.payload)
	if err != nil {
		t.Fatalf("DecodeResponse: %v", err)
	}
	return resp
}

// crash reverts visible state to the durable state and cancels in-flight
// operations, matching the simulator's crash model. Files that were created but
// never synced remain as zero-length files, just as they do on the sim disk.
func (e *testEnv) crash() {
	visible := make(map[string][]byte, len(e.durable)+len(e.visible))
	for name, b := range e.durable {
		visible[name] = cloneValue(b)
	}
	for name := range e.visible {
		if _, ok := visible[name]; !ok {
			visible[name] = nil
		}
	}
	e.visible = visible
	e.issued = nil
}

// syncAll marks every currently visible file durable. Tests use it to inject
// corruption that the recovery path must see.
func (e *testEnv) syncAll() {
	for name, b := range e.visible {
		e.durable[name] = cloneValue(b)
	}
}

func (e *testEnv) appendVisible(name string, data []byte) {
	e.visible[name] = append(e.visible[name], data...)
}

func (e *testEnv) file(name string, durable bool) []byte {
	if durable {
		return cloneValue(e.durable[name])
	}
	return cloneValue(e.visible[name])
}

func (e *testEnv) decodeResponses(t *testing.T) []Response {
	t.Helper()
	out := make([]Response, 0, len(e.sent))
	for _, msg := range e.sent {
		if msg.kind != KindResponse {
			t.Fatalf("message kind %q, want %q", msg.kind, KindResponse)
		}
		resp, err := DecodeResponse(msg.payload)
		if err != nil {
			t.Fatalf("DecodeResponse: %v", err)
		}
		out = append(out, resp)
	}
	return out
}

func bootTestNode(t *testing.T, env *testEnv, factory sim.NodeFactory) *Node {
	t.Helper()
	node := factory(env)
	n, ok := node.(*Node)
	if !ok {
		t.Fatalf("factory returned %T, want *Node", node)
	}
	n.Start()
	env.completeAll(t, n)
	return n
}

func sendTestRequest(t *testing.T, n *Node, from sim.NodeID, req Request) {
	t.Helper()
	payload, err := EncodeRequest(req)
	if err != nil {
		t.Fatalf("EncodeRequest: %v", err)
	}
	n.HandleMessage(sim.Message{From: from, To: n.id, Kind: KindRequest, Payload: payload})
}

func putOp(key, value string) Op {
	return Op{Kind: OpPut, Key: []byte(key), Value: []byte(value)}
}

func deleteOp(key string) Op {
	return Op{Kind: OpDelete, Key: []byte(key)}
}

func writeReq(id, applied uint64, ops ...Op) Request {
	return Request{Kind: RequestWrite, RequestID: id, AppliedIndex: applied, Ops: ops}
}

func getReq(id uint64, key string) Request {
	return Request{Kind: RequestGet, RequestID: id, Key: []byte(key)}
}

func mustPanic(t *testing.T, what string, fn func()) string {
	t.Helper()
	var msg string
	func() {
		defer func() {
			r := recover()
			if r == nil {
				t.Fatalf("%s did not panic", what)
			}
			msg = fmt.Sprint(r)
		}()
		fn()
	}()
	return msg
}
