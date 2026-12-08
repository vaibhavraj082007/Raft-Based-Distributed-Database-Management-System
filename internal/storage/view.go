package storage

import (
	"encoding/binary"
	"hash/fnv"
	"sort"
)

const snapshotMagic = "S3SN"

// Snapshot returns a canonical binary encoding of the node's observable
// state. It is used by the simulator state hash, so it must be deterministic:
// every map is iterated through sorted keys and no pointers or wall-clock
// values are included.
func (n *Node) Snapshot() []byte {
	b := make([]byte, 0, 256+n.state.sizeBytes())
	b = append(b, snapshotMagic...)
	b = appendU16(b, FormatVersion)
	b = appendU16(b, uint16(n.id))
	b = appendU64(b, n.incarnation)

	var flags byte
	if n.recovering {
		flags |= 1
	}
	if n.busy {
		flags |= 2
	}
	b = append(b, flags)
	b = append(b, byte(n.phase))
	b = appendU64(b, n.nextTag)
	b = appendU64(b, n.expectedTag)
	b = appendString(b, n.expectedOp)
	b = appendU64(b, n.nextBatchSeq)
	b = appendU64(b, n.lastAppliedSeq)
	b = appendU64(b, n.lastDurableSeq)
	b = appendU64(b, n.lastFlushedSeq)
	b = appendU64(b, n.appliedIndex)
	b = appendU64(b, n.manifestGeneration)
	b = appendU64(b, n.nextSSTID)
	b = appendU64(b, n.nextWALID)
	b = appendU64(b, n.manifestAppliedIndex)
	b = appendU64(b, n.immutableMaxSeq)
	b = appendU64(b, n.immutableMaxApplied)
	b = appendU64(b, n.flushes)
	b = appendU64(b, n.compactions)
	b = appendU64(b, n.currentWAL)
	b = appendU64(b, uint64(n.currentWALSize))
	b = appendU64(b, n.walTruncations)
	b = appendString(b, n.lastRecoveryNote)
	b = appendU64(b, uint64(len(n.phaseCounts)))
	for _, c := range n.phaseCounts {
		b = appendU64(b, c)
	}

	// Active memtable entries in key order.
	b = appendMemtableState(b, n.state)
	// Immutable memtable, if a flush is in progress.
	if n.immutable == nil {
		b = append(b, 0)
	} else {
		b = append(b, 1)
		b = appendMemtableState(b, n.immutable)
	}

	// Live tables in ID order.
	b = appendU32(b, uint32(len(n.tables)))
	for _, t := range n.tables {
		b = appendTableInfoState(b, t.info)
	}

	// Pending flush/compaction state. The raw manifest bytes capture the
	// generation, watermark, and table set that will be committed.
	if n.pendingFlush == nil {
		b = append(b, 0)
	} else {
		b = append(b, 1)
		b = appendTableInfoState(b, n.pendingFlush.info)
		b = appendU64(b, n.pendingFlush.maxSeq)
		b = appendU64(b, n.pendingFlush.maxApplied)
		b = appendBytes(b, n.pendingFlush.manifestData)
	}
	if n.pendingCompact == nil {
		b = append(b, 0)
	} else {
		b = append(b, 1)
		b = appendTableInfoState(b, n.pendingCompact.info)
		b = appendU32(b, uint32(len(n.pendingCompact.entries)))
		b = appendBytes(b, n.pendingCompact.manifestData)
	}

	// Recovered/live WAL segments in ID order.
	b = appendU32(b, uint32(len(n.wals)))
	for _, w := range n.wals {
		b = appendU64(b, w.id)
		b = appendU64(b, uint64(w.size))
		b = appendU64(b, w.maxSeq)
		b = appendU64(b, uint64(w.validEnd))
		if w.truncated {
			b = append(b, 1)
		} else {
			b = append(b, 0)
		}
		b = appendString(b, w.reason)
	}

	b = appendU32(b, uint32(len(n.unknownFiles)))
	for _, name := range n.unknownFiles {
		b = appendString(b, name)
	}

	// Queued requests in FIFO order.
	b = appendU32(b, uint32(len(n.queue)))
	for _, p := range n.queue {
		b = appendU16(b, uint16(p.from))
		b = appendRequestState(b, p.req)
	}

	if n.inflight == nil {
		b = append(b, 0)
	} else {
		w := n.inflight
		b = append(b, 1)
		b = appendU16(b, uint16(w.from))
		b = appendU64(b, w.seq)
		b = appendU64(b, w.segment)
		b = appendU64(b, uint64(w.recordLen))
		b = appendRequestState(b, w.req)
	}

	b = appendU64(b, n.liveDigest())
	return b
}

func (n *Node) liveDigest() uint64 {
	keys := make([]string, 0, len(n.live))
	for k := range n.live {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := fnv.New64a()
	var tmp [8]byte
	for _, k := range keys {
		e := n.live[k]
		binary.BigEndian.PutUint64(tmp[:], uint64(len(k)))
		h.Write(tmp[:])
		h.Write([]byte(k))
		binary.BigEndian.PutUint64(tmp[:], uint64(len(e.Value)))
		h.Write(tmp[:])
		h.Write(e.Value)
		binary.BigEndian.PutUint64(tmp[:], e.Seq)
		h.Write(tmp[:])
	}
	return h.Sum64()
}

func appendRequestState(b []byte, req Request) []byte {
	b = append(b, byte(req.Kind))
	b = appendU64(b, req.RequestID)
	b = appendU64(b, req.AppliedIndex)
	b = appendU32(b, uint32(len(req.Ops)))
	for _, op := range req.Ops {
		b = appendWireOp(b, op)
	}
	b = appendBytes(b, req.Key)
	return b
}

func appendString(b []byte, s string) []byte {
	return appendBytes(b, []byte(s))
}

func appendBytes(b []byte, v []byte) []byte {
	b = appendU32(b, uint32(len(v)))
	return append(b, v...)
}

func appendMemtableState(b []byte, m *memtable) []byte {
	b = appendU32(b, uint32(len(m.entries)))
	for _, e := range m.entries {
		b = appendBytes(b, e.key)
		if e.value == nil {
			b = append(b, 2)
			b = appendU32(b, 0)
		} else {
			b = append(b, 1)
			b = appendBytes(b, e.value)
		}
		b = appendU64(b, e.seq)
	}
	return b
}

func appendTableInfoState(b []byte, t TableInfo) []byte {
	b = appendU64(b, t.ID)
	b = appendU64(b, t.MinSeq)
	b = appendU64(b, t.MaxSeq)
	b = appendU32(b, t.EntryCount)
	b = appendU32(b, t.TombstoneCount)
	b = appendU64(b, t.FileSize)
	b = appendU64(b, t.ContentHash)
	b = appendBytes(b, t.SmallestKey)
	b = appendBytes(b, t.LargestKey)
	return b
}
