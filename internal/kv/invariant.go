package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"

	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// NodeSource resolves a live KV node for an invariant. It must be deterministic
// and must not mutate simulation state.
type NodeSource func(*sim.Sim, sim.NodeID) (*Node, bool)

func liveKVNode(s *sim.Sim, id sim.NodeID) (*Node, bool) {
	node, up := s.Node(id)
	if !up {
		return nil, false
	}
	n, ok := node.(*Node)
	return n, ok
}

// NewAppliedInvariant checks the applied watermark, the durable applied marker,
// and pipeline bounds.
func NewAppliedInvariant(source NodeSource) sim.Invariant {
	if source == nil {
		source = liveKVNode
	}
	return &appliedInvariant{source: source, lastDurable: make(map[sim.NodeID]uint64), marker: make(map[sim.NodeID]uint64)}
}

type appliedInvariant struct {
	source      NodeSource
	lastDurable map[sim.NodeID]uint64
	marker      map[sim.NodeID]uint64
}

func (a *appliedInvariant) Name() string { return "kv.applied" }

func (a *appliedInvariant) Check(s *sim.Sim) error {
	for _, id := range s.NodeIDs() {
		n, ok := a.source(s, id)
		if !ok {
			continue
		}
		v := n.View()
		if !v.StorageReady || !v.GenesisDone {
			continue
		}
		if prev, seen := a.lastDurable[id]; seen && v.StorageApplied < prev {
			return fmt.Errorf("node %d applied index went backwards: %d -> %d", id, prev, v.StorageApplied)
		}
		a.lastDurable[id] = v.StorageApplied

		if !n.genesisActive && v.DurableIndex != v.StorageApplied {
			return fmt.Errorf("node %d durable watermark %d, storage applied %d",
				id, v.DurableIndex, v.StorageApplied)
		}
		if checked, seen := a.marker[id]; !seen || checked != v.StorageApplied {
			if err := checkAppliedMarker(n.storageNode.View(), v.StorageApplied); err != nil {
				return fmt.Errorf("node %d: %w", id, err)
			}
			a.marker[id] = v.StorageApplied
		}
		if v.RaftReady && !v.CaughtUp && v.StorageApplied != v.BootDurableIndex {
			return fmt.Errorf("node %d not caught up but storage applied %d, boot %d",
				id, v.StorageApplied, v.BootDurableIndex)
		}
		for index := range n.pendingResponses {
			if index <= v.StorageApplied || index > v.RaftApplied {
				return fmt.Errorf("node %d pending response %d outside (%d,%d]",
					id, index, v.StorageApplied, v.RaftApplied)
			}
		}
		next := v.StorageApplied + 1
		for _, entry := range n.applyQueue {
			if entry.Index <= v.StorageApplied {
				continue
			}
			if entry.Index != next {
				return fmt.Errorf("node %d apply queue starts at %d, want %d", id, entry.Index, next)
			}
			next++
		}
		if v.CaughtUp && v.StorageApplied == v.RaftApplied &&
			(len(n.applyQueue) != 0 || len(n.pendingResponses) != 0) {
			return fmt.Errorf("node %d is caught up but has %d applies and %d pending responses",
				id, len(n.applyQueue), len(n.pendingResponses))
		}
	}
	return nil
}

func checkAppliedMarker(view storage.View, durable uint64) error {
	entry, ok := view.KV[string(appliedKey)]
	if durable == 0 {
		if !ok {
			return nil
		}
		if len(entry.Value) != 8 || binary.BigEndian.Uint64(entry.Value) != 0 {
			return fmt.Errorf("applied marker exists for zero watermark")
		}
		return nil
	}
	if !ok {
		return fmt.Errorf("applied marker missing at durable index %d", durable)
	}
	if len(entry.Value) != 8 {
		return fmt.Errorf("applied marker is %d bytes", len(entry.Value))
	}
	if got := binary.BigEndian.Uint64(entry.Value); got != durable {
		return fmt.Errorf("applied marker is %d, durable index is %d", got, durable)
	}
	return nil
}

// NewPipelineInvariant is a white-box check over the KV apply and durable
// queues, pending responses, and first-application dedup records.
func NewPipelineInvariant(source NodeSource) sim.Invariant {
	if source == nil {
		source = liveKVNode
	}
	return &pipelineInvariant{source: source}
}

type pipelineInvariant struct {
	source NodeSource
}

func (p *pipelineInvariant) Name() string { return "kv.pipeline" }

func (p *pipelineInvariant) Check(s *sim.Sim) error {
	for _, id := range s.NodeIDs() {
		n, ok := p.source(s, id)
		if !ok {
			continue
		}
		v := n.View()
		if !v.StorageReady || !v.GenesisDone {
			continue
		}

		next := v.StorageApplied + 1
		for _, entry := range n.applyQueue {
			if entry.Index <= v.StorageApplied {
				continue
			}
			if entry.Index != next {
				return fmt.Errorf("node %d apply queue entry %d, want %d", id, entry.Index, next)
			}
			next++
		}

		lastDurable := uint64(0)
		for _, batch := range n.durableQueue {
			if batch.AppliedIndex == 0 {
				continue
			}
			if batch.AppliedIndex <= lastDurable {
				return fmt.Errorf("node %d durable queue regresses at %d after %d",
					id, batch.AppliedIndex, lastDurable)
			}
			lastDurable = batch.AppliedIndex
		}

		indices := make([]uint64, 0, len(n.pendingResponses))
		for index := range n.pendingResponses {
			indices = append(indices, index)
		}
		sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
		for _, index := range indices {
			if index <= v.StorageApplied || index > v.RaftApplied {
				return fmt.Errorf("node %d pending response %d outside (%d,%d]",
					id, index, v.StorageApplied, v.RaftApplied)
			}
		}

		for _, rec := range n.appliedLog {
			if rec.Duplicate {
				continue
			}
			payload, err := EncodeRequest(rec.Request)
			if err != nil {
				return fmt.Errorf("node %d applied log request is invalid: %w", id, err)
			}
			cs := ClientSeq{ClientID: rec.Request.ClientID, Seq: rec.Request.Seq}
			cached, ok := n.dedup[cs]
			if !ok {
				return fmt.Errorf("node %d first application %d has no dedup record", id, rec.Index)
			}
			if cached.Fingerprint != commandFingerprint(payload) {
				return fmt.Errorf("node %d dedup fingerprint mismatch at index %d", id, rec.Index)
			}
		}
	}
	return nil
}

// NewDedupInvariant validates the in-memory and durable dedup records against
// the optional applied log.
func NewDedupInvariant(source NodeSource) sim.Invariant {
	if source == nil {
		source = liveKVNode
	}
	return &dedupInvariant{
		source:      source,
		lastChecked: make(map[sim.NodeID]uint64),
		incarnation: make(map[sim.NodeID]uint64),
	}
}

type dedupInvariant struct {
	source      NodeSource
	lastChecked map[sim.NodeID]uint64
	incarnation map[sim.NodeID]uint64
}

func (d *dedupInvariant) Name() string { return "kv.dedup" }

func (d *dedupInvariant) Check(s *sim.Sim) error {
	for _, id := range s.NodeIDs() {
		n, ok := d.source(s, id)
		if !ok {
			continue
		}
		v := n.View()
		if !v.StorageReady || !v.GenesisDone {
			continue
		}
		if d.incarnation[id] != v.Incarnation {
			d.incarnation[id] = v.Incarnation
			d.lastChecked[id] = 0
		}

		firstName := make(map[ClientSeq]uint64)
		for _, rec := range n.appliedLog {
			cs := ClientSeq{ClientID: rec.Request.ClientID, Seq: rec.Request.Seq}
			payload, err := EncodeRequest(rec.Request)
			if err != nil {
				return fmt.Errorf("node %d applied log request %d is invalid: %w", id, rec.Index, err)
			}
			fp := commandFingerprint(payload)
			cached, ok := n.dedup[cs]
			if !ok {
				return fmt.Errorf("node %d dedup record missing for %d/%d", id, cs.ClientID, cs.Seq)
			}
			if cached.Fingerprint != fp {
				return fmt.Errorf("node %d dedup fingerprint for %d/%d is %016x, want %016x",
					id, cs.ClientID, cs.Seq, cached.Fingerprint, fp)
			}
			if cached.Status != rec.Response.Status || cached.Found != rec.Response.Found ||
				!bytes.Equal(cached.Value, rec.Response.Value) {
				return fmt.Errorf("node %d dedup result for %d/%d does not match apply log",
					id, cs.ClientID, cs.Seq)
			}
			if rec.Duplicate {
				if first, seen := firstName[cs]; !seen {
					// The first application may predate this incarnation.
					continue
				} else if first >= rec.Index {
					return fmt.Errorf("node %d duplicate %d precedes first application %d",
						id, rec.Index, first)
				}
			} else {
				if first, seen := firstName[cs]; seen {
					return fmt.Errorf("node %d client %d seq %d applied twice (index %d after %d)",
						id, cs.ClientID, cs.Seq, rec.Index, first)
				}
				firstName[cs] = rec.Index
			}
		}

		threshold := v.StorageApplied
		if threshold <= d.lastChecked[id] {
			continue
		}
		storageKV := n.storageNode.View().KV
		for _, rec := range n.appliedLog {
			if rec.Index <= d.lastChecked[id] || rec.Index > threshold {
				continue
			}
			cs := ClientSeq{ClientID: rec.Request.ClientID, Seq: rec.Request.Seq}
			entry, ok := storageKV[string(dedupKey(cs.ClientID, cs.Seq))]
			if !ok {
				return fmt.Errorf("node %d durable dedup missing for %d/%d at index %d",
					id, cs.ClientID, cs.Seq, rec.Index)
			}
			durable, err := decodeDedupRecord(entry.Value)
			if err != nil {
				return fmt.Errorf("node %d durable dedup for %d/%d is corrupt: %w",
					id, cs.ClientID, cs.Seq, err)
			}
			cached := n.dedup[cs]
			if durable.Fingerprint != cached.Fingerprint || durable.Status != cached.Status ||
				durable.Found != cached.Found || !bytes.Equal(durable.Value, cached.Value) {
				return fmt.Errorf("node %d durable dedup for %d/%d differs from memory",
					id, cs.ClientID, cs.Seq)
			}
		}
		d.lastChecked[id] = threshold
	}
	return nil
}
