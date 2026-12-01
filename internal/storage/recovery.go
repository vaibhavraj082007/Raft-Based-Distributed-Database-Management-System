package storage

import (
	"fmt"
	"sort"

	"raftkv/internal/sim"
)

type listedWAL struct {
	id       uint64
	name     string
	size     int
	validEnd int
}

type recoveryState struct {
	walFiles    []listedWAL
	next        int
	lastSeq     uint64
	maxApplied  uint64
	truncate    *listedWAL
	rewriteData []byte
}

// handleRecoverList classifies the flat disk namespace, sorts WAL segments,
// and starts the WAL scan. Stage 3A deliberately does not understand a
// manifest or SSTables; 3B replaces this subset with the full pipeline.
func (n *Node) handleRecoverList(ev sim.IOEvent) {
	files, err := parseList(ev.Data)
	if err != nil {
		panic(fmt.Sprintf("storage: node %d file listing: %v", n.id, err))
	}
	var wals []listedWAL
	var unknown []string
	for _, f := range files {
		if f.name == manifestFile {
			panic(fmt.Sprintf("storage: node %d found %s, but stage 3A does not implement manifests",
				n.id, manifestFile))
		}
		if id, matched, err := parseWALSegmentName(f.name); matched {
			if err != nil {
				panic(fmt.Sprintf("storage: node %d %v", n.id, err))
			}
			if f.size > maxWALSegmentBytes {
				panic(fmt.Sprintf("storage: node %d WAL segment %q is %d bytes, maximum %d",
					n.id, f.name, f.size, maxWALSegmentBytes))
			}
			wals = append(wals, listedWAL{id: id, name: f.name, size: f.size})
			continue
		}
		if _, matched, err := parseSSTableName(f.name); matched {
			if err != nil {
				panic(fmt.Sprintf("storage: node %d %v", n.id, err))
			}
			panic(fmt.Sprintf("storage: node %d found %q, but stage 3A does not implement SSTables",
				n.id, f.name))
		}
		unknown = append(unknown, f.name)
	}
	sort.Slice(wals, func(i, j int) bool { return wals[i].id < wals[j].id })
	for i := 1; i < len(wals); i++ {
		if wals[i-1].id == wals[i].id {
			panic(fmt.Sprintf("storage: node %d has duplicate WAL segment ID %d", n.id, wals[i].id))
		}
	}
	n.unknownFiles = sortUnknownFiles(unknown)
	n.rec = &recoveryState{walFiles: wals}
	if len(wals) == 0 {
		n.finishRecovery()
		return
	}
	n.readNextWAL()
}

func (n *Node) readNextWAL() {
	rec := n.rec
	if rec == nil {
		panic(fmt.Sprintf("storage: node %d readNextWAL without recovery state", n.id))
	}
	if rec.next >= len(rec.walFiles) {
		if rec.truncate != nil {
			n.startRecoveryRewrite()
			return
		}
		n.finishRecovery()
		return
	}
	f := rec.walFiles[rec.next]
	tag := n.issue(PhaseRecoverWAL, sim.IORead)
	n.env.Read(tag, f.name, 0, int64(f.size))
}

func (n *Node) handleRecoverWAL(ev sim.IOEvent) {
	rec := n.rec
	if rec == nil || rec.next >= len(rec.walFiles) {
		panic(fmt.Sprintf("storage: node %d WAL read without a pending segment", n.id))
	}
	f := rec.walFiles[rec.next]
	if len(ev.Data) != f.size {
		panic(fmt.Sprintf("storage: node %d read %d bytes from %q, want %d",
			n.id, len(ev.Data), f.name, f.size))
	}

	scan := scanWAL(ev.Data, rec.lastSeq, rec.maxApplied, n.lim)
	for _, r := range scan.Records {
		if r.BatchSeq > n.lastFlushedSeq {
			n.applyOps(r.BatchSeq, r.Batch.Ops)
		}
	}
	rec.lastSeq = scan.LastSeq
	rec.maxApplied = scan.MaxApplied

	seg := walSegmentState{
		id:       f.id,
		size:     f.size,
		validEnd: scan.ValidEnd,
	}
	if len(scan.Records) > 0 {
		seg.maxSeq = scan.Records[len(scan.Records)-1].BatchSeq
	}
	if scan.Invalid {
		if scan.Hard {
			panic(fmt.Sprintf("storage: node %d WAL %s is corrupt at byte %d: %s",
				n.id, f.name, scan.ValidEnd, scan.Reason))
		}
		if rec.next != len(rec.walFiles)-1 {
			panic(fmt.Sprintf("storage: node %d WAL %s is corrupt at byte %d but is not the final segment: %s",
				n.id, f.name, scan.ValidEnd, scan.Reason))
		}
		seg.truncated = true
		seg.reason = scan.Reason
		f.validEnd = scan.ValidEnd
		rec.truncate = &f
		rec.rewriteData = cloneValue(ev.Data[:scan.ValidEnd])
	}
	n.wals = append(n.wals, seg)
	rec.next++

	if rec.next < len(rec.walFiles) {
		n.readNextWAL()
		return
	}
	if rec.truncate != nil {
		n.startRecoveryRewrite()
		return
	}
	n.finishRecovery()
}

func (n *Node) startRecoveryRewrite() {
	rec := n.rec
	if rec == nil || rec.truncate == nil {
		panic(fmt.Sprintf("storage: node %d rewrite without a truncation", n.id))
	}
	tag := n.issue(PhaseRecoverRewrite, sim.IOReplace)
	n.env.Replace(tag, rec.truncate.name, rec.rewriteData)
}

func (n *Node) handleRecoverRewrite(ev sim.IOEvent) {
	rec := n.rec
	if rec == nil || rec.truncate == nil {
		panic(fmt.Sprintf("storage: node %d rewrite completion without a truncation", n.id))
	}
	switch ev.Op {
	case sim.IOReplace:
		tag := n.issue(PhaseRecoverRewrite, sim.IOSync)
		n.env.Sync(tag)
	case sim.IOSync:
		f := rec.truncate
		seg := n.findWAL(f.id)
		if seg == nil {
			panic(fmt.Sprintf("storage: node %d truncated unknown WAL segment %d", n.id, f.id))
		}
		seg.size = f.validEnd
		seg.validEnd = f.validEnd
		reason := seg.reason
		n.walTruncations++
		n.lastRecoveryNote = fmt.Sprintf("truncated %s at %d of %d: %s",
			f.name, f.validEnd, f.size, reason)
		rec.truncate = nil
		rec.rewriteData = nil
		n.finishRecovery()
	default:
		panic(fmt.Sprintf("storage: node %d unexpected rewrite operation %s", n.id, ev.Op))
	}
}

func (n *Node) finishRecovery() {
	rec := n.rec
	if rec == nil {
		panic(fmt.Sprintf("storage: node %d finishRecovery without state", n.id))
	}
	last := n.lastFlushedSeq
	if rec.lastSeq > last {
		last = rec.lastSeq
	}
	if last == ^uint64(0) {
		panic(fmt.Sprintf("storage: node %d exhausted batch sequence", n.id))
	}
	n.lastAppliedSeq = last
	n.lastDurableSeq = last
	n.nextBatchSeq = last + 1
	if rec.maxApplied > n.appliedIndex {
		n.appliedIndex = rec.maxApplied
	}
	n.nextWALID = 1
	for _, w := range n.wals {
		if w.id+1 > n.nextWALID {
			n.nextWALID = w.id + 1
		}
	}
	n.currentWAL = 0
	n.currentWALSize = 0
	n.recovering = false
	n.rec = nil
	n.idle()
	n.processQueue()
}
