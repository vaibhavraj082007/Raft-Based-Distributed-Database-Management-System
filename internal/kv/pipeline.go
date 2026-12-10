package kv

import (
	"fmt"

	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// drainApply converts queued applied entries into one storage batch per Raft
// index. Entries at or below the durable watermark are recovery replay and are
// skipped. Submission is direct; durability is signalled by OnDurable.
func (n *Node) drainApply() bool {
	progressed := false
	for len(n.applyQueue) > 0 {
		entry := n.applyQueue[0]
		n.applyQueue = n.applyQueue[1:]
		progressed = true
		if entry.Index <= n.durableIndex {
			continue
		}
		if entry.Index != n.submittedIndex+1 {
			panic(fmt.Sprintf("kv: node %d apply queue gap: last submitted %d, entry %d",
				n.id, n.submittedIndex, entry.Index))
		}
		ops, _, _ := n.applyEntry(entry)
		n.submitStorageWrite(entry.Index, ops)
		n.submittedIndex = entry.Index
	}
	return progressed
}

func (n *Node) submitStorageWrite(index uint64, ops []storage.Op) {
	req := storage.Request{
		Kind:         storage.RequestWrite,
		RequestID:    index,
		AppliedIndex: index,
		Ops:          ops,
	}
	payload, err := storage.EncodeRequest(req)
	if err != nil {
		panic(fmt.Sprintf("kv: node %d encoding storage batch %d: %v", n.id, index, err))
	}
	n.storageNode.HandleMessage(sim.Message{
		From: n.id, To: n.id, Kind: storage.KindRequest, Payload: payload,
	})
}

// drainDurable advances the durable watermark and sends responses for batches
// whose Raft index is now on disk.
func (n *Node) drainDurable() bool {
	progressed := false
	for len(n.durableQueue) > 0 {
		batch := n.durableQueue[0]
		n.durableQueue = n.durableQueue[1:]
		progressed = true
		if batch.AppliedIndex == 0 {
			n.onGenesisDurable()
			continue
		}
		if batch.AppliedIndex <= n.durableIndex {
			panic(fmt.Sprintf("kv: node %d durable regression: batch %d, watermark %d",
				n.id, batch.AppliedIndex, n.durableIndex))
		}
		if !hasAppliedOp(batch, batch.AppliedIndex) {
			panic(fmt.Sprintf("kv: node %d batch %d is missing its applied op", n.id, batch.AppliedIndex))
		}
		n.durableIndex = batch.AppliedIndex
		n.logicalDirty = true
		resp, ok := n.pendingResponses[batch.AppliedIndex]
		if !ok {
			continue
		}
		view := n.raftNode.View()
		resp.Term = view.Term
		resp.LeaderID = view.LeaderID
		resp.AppliedIndex = batch.AppliedIndex
		if n.cfg.ObserveResponse != nil {
			n.cfg.ObserveResponse(cloneResponse(resp), n.storageNode.View())
		}
		n.sendResponse(resp)
		n.raftNode.AckClient(batch.AppliedIndex)
		delete(n.pendingResponses, batch.AppliedIndex)
	}
	return progressed
}
