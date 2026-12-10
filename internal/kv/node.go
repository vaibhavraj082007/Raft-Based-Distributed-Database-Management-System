package kv

import (
	"fmt"

	"raftkv/internal/raft"
	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

const (
	// KindRequest carries an encoded client Request to a KV replica.
	KindRequest = "kv.request"
	// KindResponse carries an encoded client Response from a KV replica.
	KindResponse = "kv.response"
)

// Node is one deterministic KV replica. It embeds a Raft actor and a storage
// actor on the same simulated disk, with all callbacks executed on the
// simulator goroutine.
type Node struct {
	env sim.Env
	cfg Config
	id  sim.NodeID

	raftEnv     *subEnv
	storageEnv  *subEnv
	raftNode    *raft.Node
	storageNode *storage.Node

	storageReady  bool
	genesisDone   bool
	genesisActive bool
	raftStarted   bool

	genesisQueue     [][]storage.Op
	genesisNext      int
	genesisCompleted int
	nextBootRequest  uint64

	preRaftInbox      []sim.Message
	localStorageInbox []sim.Message

	applyQueue   []raft.Entry
	durableQueue []storage.Batch

	userKV map[string][]byte
	dedup  map[ClientSeq]DedupRecord

	durableIndex     uint64
	submittedIndex   uint64
	bootDurableIndex uint64

	pendingResponses map[uint64]Response
	appliedLog       []AppliedCommand

	logicalCache uint64
	logicalDirty bool

	incarnation uint64
}

// NewFactory returns a sim.NodeFactory. Each boot creates a fresh Node and
// increments the incarnation counter; the simulated disk survives a crash.
func NewFactory(cfg Config) sim.NodeFactory {
	cfg = normalizeConfig(cfg)
	validateConfig(cfg)
	peers := append([]sim.NodeID(nil), cfg.Peers...)
	cfg.Peers = peers
	initial := make(map[string][]byte, len(cfg.InitialState))
	for key, value := range cfg.InitialState {
		initial[key] = cloneBytes(value)
	}
	cfg.InitialState = initial
	var incarnation uint64
	var current *Node
	raftFactory := raft.NewFactory(raft.Config{
		ID:                 cfg.ID,
		Peers:              peers,
		HeartbeatInterval:  cfg.HeartbeatInterval,
		ElectionTimeoutMin: cfg.ElectionTimeoutMin,
		ElectionTimeoutMax: cfg.ElectionTimeoutMax,
		MaxAppendEntries:   cfg.MaxAppendEntries,
		Apply: func(entry raft.Entry) {
			if current == nil {
				panic("kv: Raft apply before the KV node was constructed")
			}
			current.onApply(entry)
		},
		SuppressClientResponses: true,
	})
	storageFactory := storage.NewFactory(storage.Config{
		FlushEntries:        cfg.StorageFlushEntries,
		FlushBytes:          cfg.StorageFlushBytes,
		WALSegmentBytes:     cfg.StorageWALSegmentBytes,
		CompactionThreshold: cfg.StorageCompactionThreshold,
		OnDurable: func(batch storage.Batch) {
			if current == nil {
				panic("kv: storage durable callback before the KV node was constructed")
			}
			current.onDurable(batch)
		},
	})
	return func(env sim.Env) sim.Node {
		incarnation++
		n := &Node{
			env:              env,
			cfg:              cfg,
			id:               env.ID(),
			userKV:           make(map[string][]byte),
			dedup:            make(map[ClientSeq]DedupRecord),
			pendingResponses: make(map[uint64]Response),
			incarnation:      incarnation,
			logicalDirty:     true,
		}
		current = n
		n.raftEnv = &subEnv{
			parent:           env,
			domain:           tagDomainRaft,
			prefix:           "raft/",
			deliver:          n.deliverLocal,
			forbidClientResp: true,
		}
		n.storageEnv = &subEnv{
			parent:  env,
			domain:  tagDomainStorage,
			prefix:  "store/",
			deliver: n.deliverLocal,
		}
		n.raftNode = raftFactory(n.raftEnv).(*raft.Node)
		n.storageNode = storageFactory(n.storageEnv).(*storage.Node)
		return n
	}
}

func (n *Node) Start() {
	n.storageReady = false
	n.genesisDone = false
	n.genesisActive = false
	n.raftStarted = false
	n.storageNode.Start()
	n.drain()
}

func (n *Node) HandleMessage(msg sim.Message) {
	switch msg.Kind {
	case KindRequest:
		n.handleRequest(msg)
	case storage.KindRequest:
		n.storageNode.HandleMessage(msg)
	case raft.KindVoteRequest, raft.KindVoteResponse,
		raft.KindAppendRequest, raft.KindAppendResponse,
		raft.KindClientRequest, raft.KindClientResponse:
		if n.raftStarted {
			n.raftNode.HandleMessage(msg)
		} else {
			if len(n.preRaftInbox) >= 1024 {
				panic(fmt.Sprintf("kv: node %d pre-Raft inbox overflow", n.id))
			}
			n.preRaftInbox = append(n.preRaftInbox, sim.Message{
				From: msg.From, To: msg.To, Kind: msg.Kind, Payload: cloneBytes(msg.Payload),
			})
		}
	default:
		// Unknown message kinds are ignored for forward compatibility.
	}
	n.drain()
}

func (n *Node) HandleTimer(ev sim.TimerEvent) {
	domain, tag := decodeTag(ev.Tag)
	switch domain {
	case tagDomainRaft:
		if !n.raftStarted {
			panic(fmt.Sprintf("kv: node %d Raft timer before Raft started", n.id))
		}
		n.raftNode.HandleTimer(sim.TimerEvent{ID: ev.ID, Tag: tag})
	case tagDomainStorage:
		n.storageNode.HandleTimer(sim.TimerEvent{ID: ev.ID, Tag: tag})
	default:
		panic(fmt.Sprintf("kv: node %d timer with unknown tag domain %d", n.id, domain))
	}
	n.drain()
}

func (n *Node) HandleIO(ev sim.IOEvent) {
	domain, tag := decodeTag(ev.Tag)
	ev.Tag = tag
	switch domain {
	case tagDomainRaft:
		if !n.raftStarted {
			panic(fmt.Sprintf("kv: node %d Raft I/O before Raft started", n.id))
		}
		n.raftNode.HandleIO(ev)
	case tagDomainStorage:
		n.storageNode.HandleIO(n.storageEnv.filterIO(ev))
	default:
		panic(fmt.Sprintf("kv: node %d I/O with unknown tag domain %d", n.id, domain))
	}
	n.drain()
}

func (n *Node) deliverLocal(msg sim.Message) {
	n.localStorageInbox = append(n.localStorageInbox, msg)
}

// drain processes all callbacks in the fixed order local inbox, boot progress,
// apply queue, durable queue. Callbacks never re-enter Raft or storage
// directly; they only append to these queues.
func (n *Node) drain() {
	for i := 0; i < 10000; i++ {
		progressed := false
		if n.drainLocalInbox() {
			progressed = true
		}
		if n.advanceBoot() {
			progressed = true
		}
		if n.drainApply() {
			progressed = true
		}
		if n.drainDurable() {
			progressed = true
		}
		if !progressed {
			return
		}
	}
	panic(fmt.Sprintf("kv: node %d drain did not settle", n.id))
}

func (n *Node) drainLocalInbox() bool {
	progressed := false
	for len(n.localStorageInbox) > 0 {
		msg := n.localStorageInbox[0]
		n.localStorageInbox = n.localStorageInbox[1:]
		progressed = true
		switch msg.Kind {
		case storage.KindResponse:
			n.handleStorageResponse(msg)
		default:
			panic(fmt.Sprintf("kv: node %d unexpected local message kind %q", n.id, msg.Kind))
		}
	}
	return progressed
}

func (n *Node) handleStorageResponse(msg sim.Message) {
	resp, err := storage.DecodeResponse(msg.Payload)
	if err != nil {
		panic(fmt.Sprintf("kv: node %d malformed storage response: %v", n.id, err))
	}
	if resp.Err != "" {
		panic(fmt.Sprintf("kv: node %d storage rejected a validated batch: %s", n.id, resp.Err))
	}
}

func (n *Node) handleRequest(msg sim.Message) {
	req, err := DecodeRequest(msg.Payload)
	if err != nil {
		n.sendError(msg.From, 0, fmt.Sprintf("malformed request: %v", err))
		return
	}
	if msg.From != req.ClientID {
		panic(fmt.Sprintf("kv: node %d request from %d claims client %d", n.id, msg.From, req.ClientID))
	}
	if isReplicaID(n.cfg, req.ClientID) {
		panic(fmt.Sprintf("kv: node %d client ID %d collides with a replica ID", n.id, req.ClientID))
	}

	if !n.raftStarted {
		n.sendStatus(req, StatusRetry, 0, 0)
		return
	}
	view, ok := n.RaftView()
	if !ok || view.Recovering {
		n.sendStatus(req, StatusRetry, 0, 0)
		return
	}
	if view.Role != raft.Leader {
		n.sendStatus(req, StatusNotLeader, view.Term, view.LeaderID)
		return
	}

	payload := raft.EncodeClientRequest(raft.ClientRequest{
		ClientID: req.ClientID,
		Seq:      req.Seq,
		Data:     cloneBytes(msg.Payload),
	})
	n.raftNode.HandleMessage(sim.Message{
		From:    req.ClientID,
		To:      n.id,
		Kind:    raft.KindClientRequest,
		Payload: payload,
	})
}

func (n *Node) sendStatus(req Request, status Status, term uint64, leader sim.NodeID) {
	resp := Response{
		Kind:     req.Kind,
		Status:   status,
		ClientID: req.ClientID,
		Seq:      req.Seq,
		Term:     term,
		LeaderID: leader,
	}
	n.sendResponse(resp)
}

func (n *Node) sendError(client sim.NodeID, seq uint64, message string) {
	if len(message) > MaxErrorBytes {
		message = message[:MaxErrorBytes]
	}
	n.sendResponse(Response{
		Status:   StatusError,
		ClientID: client,
		Seq:      seq,
		Err:      message,
	})
}

func (n *Node) sendResponse(resp Response) {
	payload, err := EncodeResponse(resp)
	if err != nil {
		panic(fmt.Sprintf("kv: node %d encoding response: %v", n.id, err))
	}
	n.env.Send(resp.ClientID, KindResponse, payload)
}

func (n *Node) onApply(entry raft.Entry) {
	if n.cfg.ObserveApply != nil {
		n.cfg.ObserveApply(cloneRaftEntry(entry))
	}
	n.applyQueue = append(n.applyQueue, cloneRaftEntry(entry))
}

func (n *Node) onDurable(batch storage.Batch) {
	n.durableQueue = append(n.durableQueue, cloneStorageBatch(batch))
}

func cloneRaftEntry(entry raft.Entry) raft.Entry {
	entry.Data = cloneBytes(entry.Data)
	return entry
}

func cloneStorageBatch(batch storage.Batch) storage.Batch {
	out := storage.Batch{AppliedIndex: batch.AppliedIndex, Ops: make([]storage.Op, len(batch.Ops))}
	for i, op := range batch.Ops {
		out.Ops[i] = storage.Op{Kind: op.Kind, Key: cloneBytes(op.Key), Value: cloneBytes(op.Value)}
	}
	return out
}
