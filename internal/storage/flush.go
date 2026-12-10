package storage

import (
	"fmt"

	"raftkv/internal/sim"
)

// flushState is the in-flight flush pipeline. All bytes are built before the
// first disk operation so a crash simply discards this state.
type flushState struct {
	id           uint64
	info         TableInfo
	entries      []memEntry
	data         []byte
	maxSeq       uint64
	maxApplied   uint64
	newManifest  manifestState
	manifestData []byte
}

func sstName(id uint64) string {
	return fmt.Sprintf("%s%06d%s", sstPrefix, id, sstSuffix)
}

// flushDue reports whether the active memtable has reached either threshold.
func (n *Node) flushDue() bool {
	return n.state.entryCount() >= n.cfg.FlushEntries ||
		n.state.sizeBytes() >= n.cfg.FlushBytes
}

// committedManifest returns a deep copy of the durable manifest state plus the
// current allocation counters. It is never mutated in place.
func (n *Node) committedManifest() manifestState {
	m := manifestState{
		Generation:     n.manifestGeneration,
		LastFlushedSeq: n.lastFlushedSeq,
		AppliedIndex:   n.manifestAppliedIndex,
		NextSSTID:      n.nextSSTID,
		NextWALID:      n.nextWALID,
		Tables:         make([]TableInfo, len(n.tables)),
	}
	for i, t := range n.tables {
		m.Tables[i] = cloneTableInfo(t.info)
	}
	return m
}

// startFlush freezes the active memtable, encodes the immutable table and the
// manifest that will commit it, then starts the write/sync/manifest pipeline.
func (n *Node) startFlush() {
	if n.immutable != nil {
		panic(fmt.Sprintf("storage: node %d started a flush with an immutable memtable", n.id))
	}
	if n.pendingFlush != nil || n.pendingCompact != nil {
		panic(fmt.Sprintf("storage: node %d started a flush while a pipeline was busy", n.id))
	}

	id := n.nextSSTID
	n.nextSSTID++
	n.immutable = n.state
	n.immutableMaxSeq = n.lastAppliedSeq
	n.immutableMaxApplied = n.appliedIndex
	n.state = newMemtable()

	entries := n.immutable.cloneEntries()
	data, info, err := encodeSSTable(id, entries, n.lim)
	if err != nil {
		panic(fmt.Sprintf("storage: node %d encoding flush table %d: %v", n.id, id, err))
	}
	m := n.committedManifest()
	m.Generation++
	m.LastFlushedSeq = n.immutableMaxSeq
	if n.immutableMaxApplied > m.AppliedIndex {
		m.AppliedIndex = n.immutableMaxApplied
	}
	m.NextSSTID = n.nextSSTID
	m.NextWALID = n.nextWALID
	m.Tables = append(m.Tables, cloneTableInfo(info))
	manifestData, err := encodeManifest(m, n.lim)
	if err != nil {
		panic(fmt.Sprintf("storage: node %d encoding flush manifest: %v", n.id, err))
	}

	n.pendingFlush = &flushState{
		id:           id,
		info:         info,
		entries:      entries,
		data:         data,
		maxSeq:       n.immutableMaxSeq,
		maxApplied:   n.immutableMaxApplied,
		newManifest:  m,
		manifestData: manifestData,
	}
	n.busy = true
	tag := n.issue(PhaseFlushWrite, sim.IOReplace)
	n.env.Replace(tag, sstName(id), data)
}

func (n *Node) handleFlushWrite(sim.IOEvent) {
	if n.pendingFlush == nil {
		panic(fmt.Sprintf("storage: node %d flush write completion without a flush", n.id))
	}
	tag := n.issue(PhaseFlushSync, sim.IOSync)
	n.env.SyncFile(tag, sstName(n.pendingFlush.id))
}

func (n *Node) handleFlushSync(sim.IOEvent) {
	if n.pendingFlush == nil {
		panic(fmt.Sprintf("storage: node %d flush sync completion without a flush", n.id))
	}
	tag := n.issue(PhaseFlushManifestWrite, sim.IOReplace)
	n.env.Replace(tag, manifestFile, n.pendingFlush.manifestData)
}

func (n *Node) handleFlushManifestWrite(sim.IOEvent) {
	if n.pendingFlush == nil {
		panic(fmt.Sprintf("storage: node %d flush manifest write completion without a flush", n.id))
	}
	tag := n.issue(PhaseFlushManifestSync, sim.IOSync)
	n.env.SyncFile(tag, manifestFile)
}

// handleFlushManifestSync is the flush commit point. Only after the manifest
// sync completion does the table become live in memory and the WAL watermark
// advance.
func (n *Node) handleFlushManifestSync(sim.IOEvent) {
	fs := n.pendingFlush
	if fs == nil {
		panic(fmt.Sprintf("storage: node %d flush manifest sync completion without a flush", n.id))
	}
	n.pendingFlush = nil
	n.tables = append(n.tables, &tableState{info: fs.info, entries: fs.entries})
	n.immutable = nil
	n.immutableMaxSeq = 0
	n.immutableMaxApplied = 0
	n.manifestGeneration = fs.newManifest.Generation
	n.lastFlushedSeq = fs.newManifest.LastFlushedSeq
	n.manifestAppliedIndex = fs.newManifest.AppliedIndex
	if n.appliedIndex < n.manifestAppliedIndex {
		n.appliedIndex = n.manifestAppliedIndex
	}
	if n.lastDurableSeq < n.lastFlushedSeq {
		n.lastDurableSeq = n.lastFlushedSeq
	}
	n.flushes++

	if len(n.tables) >= n.cfg.CompactionThreshold {
		n.startCompaction()
		return
	}
	n.settlePipeline()
}

// settlePipeline leaves the disk pipeline idle and resumes queued requests.
// A post-recovery flush or compaction keeps recovering=true until it finishes
// so queued reads and writes cannot observe a partially installed state.
func (n *Node) settlePipeline() {
	n.busy = false
	n.idle()
	if n.recovering {
		n.recovering = false
	}
	n.processQueue()
}
