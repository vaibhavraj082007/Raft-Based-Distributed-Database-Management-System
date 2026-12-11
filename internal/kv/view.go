package kv

import (
	"fmt"
	"sort"
	"strings"

	"raftkv/internal/raft"
	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// View is a read-only snapshot of a live KV node for scenarios and invariants.
// It must not mutate node state or consume randomness.
type View struct {
	ID          sim.NodeID
	Incarnation uint64

	StorageReady bool
	GenesisDone  bool
	RaftReady    bool

	DurableIndex     uint64 // storage.View.AppliedIndex
	BootDurableIndex uint64 // storage watermark when this incarnation booted
	CaughtUp         bool   // Raft.LastApplied >= BootDurableIndex

	RaftApplied uint64
	RaftCommit  uint64

	QueuedApplies     int
	PendingResponses  int
	InflightBatches   int
	LocalInboxDepth   int
	PreRaftInboxDepth int

	UserKV      map[string][]byte
	Dedup       map[ClientSeq]DedupRecord
	AppliedLog  []AppliedCommand
	LogicalHash uint64

	StorageApplied  uint64
	StorageBusy     bool
	StoragePhase    storage.Phase
	StorageInflight bool
	StorageQueue    int

	Raft raft.View
}

// RaftView returns the embedded Raft view. It reports false before Raft starts.
func (n *Node) RaftView() (raft.View, bool) {
	if !n.raftStarted {
		return raft.View{}, false
	}
	return n.raftNode.View(), true
}

// StorageView returns the embedded storage view.
func (n *Node) StorageView() storage.View {
	return n.storageNode.View()
}

// StorageMetadataView returns the storage metadata view without copying the
// logical KV map. Scenario metadata invariants use it on every step.
func (n *Node) StorageMetadataView() storage.View {
	return n.storageNode.MetadataView()
}

// View returns a read-only copy of the node's observable state.
func (n *Node) View() View {
	sv := n.storageNode.Summary()
	view := View{
		ID:                n.id,
		Incarnation:       n.incarnation,
		StorageReady:      n.storageReady,
		GenesisDone:       n.genesisDone,
		RaftReady:         false,
		DurableIndex:      n.durableIndex,
		BootDurableIndex:  n.bootDurableIndex,
		QueuedApplies:     len(n.applyQueue),
		PendingResponses:  len(n.pendingResponses),
		LocalInboxDepth:   len(n.localStorageInbox),
		PreRaftInboxDepth: len(n.preRaftInbox),
		UserKV:            n.userKV,
		Dedup:             n.dedup,
		StorageApplied:    sv.AppliedIndex,
		StorageBusy:       sv.Busy,
		StoragePhase:      sv.Phase,
		StorageInflight:   sv.Inflight,
		StorageQueue:      sv.QueueDepth,
	}
	view.AppliedLog = n.appliedLog
	if n.raftStarted {
		rv := n.raftNode.View()
		view.Raft = rv
		view.RaftReady = !rv.Recovering
		view.RaftApplied = rv.LastApplied
		view.RaftCommit = rv.CommitIndex
		view.CaughtUp = !rv.Recovering && rv.LastApplied >= n.bootDurableIndex
	}
	view.LogicalHash = n.logicalHash()
	return view
}

// LogicalHash is the convergence contract: sorted user key/value bytes, sorted
// dedup records, and the durable applied watermark. It never includes storage
// sequence numbers, WAL ids, or table layout.
func (n *Node) LogicalHash() uint64 {
	return n.logicalHash()
}

func (n *Node) logicalHash() uint64 {
	if !n.logicalDirty {
		return n.logicalCache
	}
	h := newFingerprint()
	h.writeBytes([]byte("K4LH"))
	h.writeU64(KVFormatVersion)
	h.writeU64(n.durableIndex)

	keys := sortedUserKeys(n.userKV)
	h.writeU64(uint64(len(keys)))
	for _, key := range keys {
		h.writeBytes([]byte(key))
		h.writeBytes(n.userKV[key])
	}

	cs := make([]ClientSeq, 0, len(n.dedup))
	for key := range n.dedup {
		cs = append(cs, key)
	}
	sort.Slice(cs, func(i, j int) bool {
		if cs[i].ClientID != cs[j].ClientID {
			return cs[i].ClientID < cs[j].ClientID
		}
		return cs[i].Seq < cs[j].Seq
	})
	h.writeU64(uint64(len(cs)))
	for _, key := range cs {
		rec := n.dedup[key]
		h.writeU64(uint64(key.ClientID))
		h.writeU64(key.Seq)
		h.writeU64(rec.Fingerprint)
		h.writeU64(uint64(rec.Status))
		if rec.Found {
			h.writeU64(1)
		} else {
			h.writeU64(0)
		}
		h.writeBytes(rec.Value)
	}
	n.logicalCache = h.sum64()
	n.logicalDirty = false
	return n.logicalCache
}

// Snapshot is a canonical encoding of all behavior-affecting state.
func (n *Node) Snapshot() []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "kv id=%d inc=%d storage-ready=%t genesis=%t raft-started=%t durable=%d submitted=%d boot=%d next-boot-req=%d genesis-active=%t next=%d completed=%d\n",
		n.id, n.incarnation, n.storageReady, n.genesisDone, n.raftStarted,
		n.durableIndex, n.submittedIndex, n.bootDurableIndex, n.nextBootRequest, n.genesisActive,
		n.genesisNext, n.genesisCompleted)
	fmt.Fprintf(&b, "cfg peers=%d", len(n.cfg.Peers))
	for _, peer := range n.cfg.Peers {
		fmt.Fprintf(&b, " %d", peer)
	}
	fmt.Fprintf(&b, " hb=%d emin=%d emax=%d maxappend=%d track=%t\n",
		n.cfg.HeartbeatInterval, n.cfg.ElectionTimeoutMin, n.cfg.ElectionTimeoutMax,
		n.cfg.MaxAppendEntries, n.cfg.TrackApplied)

	fmt.Fprintf(&b, "user %d\n", len(n.userKV))
	for _, key := range sortedUserKeys(n.userKV) {
		fmt.Fprintf(&b, "%x %x\n", []byte(key), n.userKV[key])
	}

	cs := make([]ClientSeq, 0, len(n.dedup))
	for key := range n.dedup {
		cs = append(cs, key)
	}
	sort.Slice(cs, func(i, j int) bool {
		if cs[i].ClientID != cs[j].ClientID {
			return cs[i].ClientID < cs[j].ClientID
		}
		return cs[i].Seq < cs[j].Seq
	})
	fmt.Fprintf(&b, "dedup %d\n", len(cs))
	for _, key := range cs {
		rec := n.dedup[key]
		fmt.Fprintf(&b, "%d %d %d %d %t %x\n",
			key.ClientID, key.Seq, rec.Version, rec.Fingerprint, rec.Found, rec.Value)
	}

	indices := make([]uint64, 0, len(n.pendingResponses))
	for index := range n.pendingResponses {
		indices = append(indices, index)
	}
	sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
	fmt.Fprintf(&b, "pending %d\n", len(indices))
	for _, index := range indices {
		resp := n.pendingResponses[index]
		fmt.Fprintf(&b, "%d %d %d %d %d %t %s %x\n",
			index, resp.Kind, resp.Status, resp.ClientID, resp.Seq,
			resp.Found, resp.Err, resp.Value)
	}

	fmt.Fprintf(&b, "appliedlog %d\n", len(n.appliedLog))
	for _, rec := range n.appliedLog {
		fmt.Fprintf(&b, "%d %d %t %d %d %d %d %t %x\n",
			rec.Index, rec.Term, rec.Duplicate, rec.Request.Kind,
			rec.Request.ClientID, rec.Request.Seq, rec.Response.Status,
			rec.Response.Found, rec.Response.Value)
	}

	fmt.Fprintf(&b, "applyqueue %d\n", len(n.applyQueue))
	for _, entry := range n.applyQueue {
		fmt.Fprintf(&b, "%d %d %d %x\n", entry.Index, entry.Term, entry.Kind, entry.Data)
	}

	fmt.Fprintf(&b, "durablequeue %d\n", len(n.durableQueue))
	for _, batch := range n.durableQueue {
		fmt.Fprintf(&b, "%d %d\n", batch.AppliedIndex, len(batch.Ops))
	}

	fmt.Fprintf(&b, "genesisqueue %d\n", len(n.genesisQueue)-n.genesisNext)
	for i := n.genesisNext; i < len(n.genesisQueue); i++ {
		fmt.Fprintf(&b, "chunk %d %d\n", i, len(n.genesisQueue[i]))
		for _, op := range n.genesisQueue[i] {
			fmt.Fprintf(&b, "%d %x %x\n", op.Kind, op.Key, op.Value)
		}
	}

	fmt.Fprintf(&b, "local %d\n", len(n.localStorageInbox))
	for _, msg := range n.localStorageInbox {
		fmt.Fprintf(&b, "%d %d %s %x\n", msg.From, msg.To, msg.Kind, msg.Payload)
	}
	fmt.Fprintf(&b, "preraft %d\n", len(n.preRaftInbox))
	for _, msg := range n.preRaftInbox {
		fmt.Fprintf(&b, "%d %d %s %x\n", msg.From, msg.To, msg.Kind, msg.Payload)
	}

	raftSnap := n.raftNode.Snapshot()
	storageSnap := n.storageNode.Snapshot()
	fmt.Fprintf(&b, "raft %d\n", len(raftSnap))
	b.Write(raftSnap)
	fmt.Fprintf(&b, "storage %d\n", len(storageSnap))
	b.Write(storageSnap)
	return []byte(b.String())
}
