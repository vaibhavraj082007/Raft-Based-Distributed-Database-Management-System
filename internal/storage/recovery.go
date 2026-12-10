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

type listedTable struct {
	id   uint64
	name string
	size int
}

type recoveryState struct {
	walFiles   []listedWAL
	walNext    int
	lastSeq    uint64
	maxApplied uint64
	truncate   *listedWAL
	rewrite    []byte

	tableFiles   []listedTable
	tableByID    map[uint64]listedTable
	liveTables   []TableInfo
	tableNext    int
	maxSSTID     uint64
	maxWALID     uint64
	manifestSize int

	needInitialManifest bool
	initialManifest     manifestState
	initialManifestData []byte
}

// handleRecoverList classifies the flat disk namespace. Recovery order is:
// manifest, live SSTables oldest-to-newest, WAL segments, final-segment tail
// repair, and (for a fresh disk) the initial manifest.
func (n *Node) handleRecoverList(ev sim.IOEvent) {
	files, err := parseList(ev.Data)
	if err != nil {
		panic(fmt.Sprintf("storage: node %d file listing: %v", n.id, err))
	}
	var wals []listedWAL
	var tables []listedTable
	var unknown []string
	manifestSize := -1
	for _, f := range files {
		if f.name == manifestFile {
			manifestSize = f.size
			continue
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
		if id, matched, err := parseSSTableName(f.name); matched {
			if err != nil {
				panic(fmt.Sprintf("storage: node %d %v", n.id, err))
			}
			if f.size > maxSSTableBytes {
				panic(fmt.Sprintf("storage: node %d SSTable %q is %d bytes, maximum %d",
					n.id, f.name, f.size, maxSSTableBytes))
			}
			tables = append(tables, listedTable{id: id, name: f.name, size: f.size})
			continue
		}
		unknown = append(unknown, f.name)
	}
	sort.Slice(wals, func(i, j int) bool { return wals[i].id < wals[j].id })
	for i := 1; i < len(wals); i++ {
		if wals[i-1].id == wals[i].id {
			panic(fmt.Sprintf("storage: node %d has duplicate WAL segment ID %d", n.id, wals[i].id))
		}
	}
	sort.Slice(tables, func(i, j int) bool { return tables[i].id < tables[j].id })
	tableByID := make(map[uint64]listedTable, len(tables))
	rec := &recoveryState{
		walFiles:     wals,
		tableFiles:   tables,
		tableByID:    tableByID,
		manifestSize: manifestSize,
	}
	for i, t := range tables {
		if i > 0 && tables[i-1].id == t.id {
			panic(fmt.Sprintf("storage: node %d has duplicate SSTable ID %d", n.id, t.id))
		}
		tableByID[t.id] = t
		if t.id > rec.maxSSTID {
			rec.maxSSTID = t.id
		}
	}
	for _, w := range wals {
		if w.id > rec.maxWALID {
			rec.maxWALID = w.id
		}
	}
	n.unknownFiles = sortUnknownFiles(unknown)
	n.rec = rec

	if manifestSize > 0 {
		tag := n.issue(PhaseRecoverManifest, sim.IORead)
		n.env.Read(tag, manifestFile, 0, int64(manifestSize))
		return
	}
	// A missing or zero-length manifest is only a fresh engine when no SSTable
	// exists. Otherwise a table's parent manifest was lost or corrupted.
	if len(tables) > 0 {
		panic(fmt.Sprintf("storage: node %d has %d SSTable(s) but no manifest", n.id, len(tables)))
	}
	rec.needInitialManifest = true
	n.startWALRecovery()
}

func (n *Node) handleRecoverManifest(ev sim.IOEvent) {
	rec := n.rec
	if rec == nil {
		panic(fmt.Sprintf("storage: node %d manifest read without recovery state", n.id))
	}
	if len(ev.Data) != rec.manifestSize {
		panic(fmt.Sprintf("storage: node %d read %d bytes from %s, want %d",
			n.id, len(ev.Data), manifestFile, rec.manifestSize))
	}
	m, err := decodeManifest(ev.Data, n.lim)
	if err != nil {
		panic(fmt.Sprintf("storage: node %d loading manifest: %v", n.id, err))
	}
	for _, t := range m.Tables {
		listed, ok := rec.tableByID[t.ID]
		if !ok {
			panic(fmt.Sprintf("storage: node %d manifest references missing table %d", n.id, t.ID))
		}
		if uint64(listed.size) != t.FileSize {
			panic(fmt.Sprintf("storage: node %d table %d is %d bytes, manifest says %d",
				n.id, t.ID, listed.size, t.FileSize))
		}
	}
	n.manifestGeneration = m.Generation
	n.lastFlushedSeq = m.LastFlushedSeq
	n.manifestAppliedIndex = m.AppliedIndex
	n.appliedIndex = m.AppliedIndex
	n.nextSSTID = m.NextSSTID
	n.nextWALID = m.NextWALID
	rec.liveTables = m.Tables
	rec.tableNext = 0
	if orphans := len(rec.tableFiles) - len(m.Tables); orphans > 0 {
		n.lastRecoveryNote = fmt.Sprintf("ignored %d orphan sstable(s)", orphans)
	}
	if len(m.Tables) == 0 {
		n.startWALRecovery()
		return
	}
	n.readNextTable()
}

func (n *Node) readNextTable() {
	rec := n.rec
	if rec == nil {
		panic(fmt.Sprintf("storage: node %d table read without recovery state", n.id))
	}
	if rec.tableNext >= len(rec.liveTables) {
		n.startWALRecovery()
		return
	}
	ti := rec.liveTables[rec.tableNext]
	listed, ok := rec.tableByID[ti.ID]
	if !ok {
		panic(fmt.Sprintf("storage: node %d live table %d is no longer listed", n.id, ti.ID))
	}
	tag := n.issue(PhaseRecoverTable, sim.IORead)
	n.env.Read(tag, listed.name, 0, int64(listed.size))
}

func (n *Node) handleRecoverTable(ev sim.IOEvent) {
	rec := n.rec
	if rec == nil || rec.tableNext >= len(rec.liveTables) {
		panic(fmt.Sprintf("storage: node %d table read without a pending table", n.id))
	}
	want := rec.liveTables[rec.tableNext]
	if len(ev.Data) != int(want.FileSize) {
		panic(fmt.Sprintf("storage: node %d read %d bytes from table %d, want %d",
			n.id, len(ev.Data), want.ID, want.FileSize))
	}
	info, entries, err := decodeSSTable(ev.Data, n.lim)
	if err != nil {
		panic(fmt.Sprintf("storage: node %d loading table %d: %v", n.id, want.ID, err))
	}
	if !tableInfoEqual(info, want) {
		panic(fmt.Sprintf("storage: node %d table %d metadata does not match the manifest", n.id, want.ID))
	}
	n.tables = append(n.tables, &tableState{info: info, entries: entries})
	// Apply oldest-to-newest; later tables overwrite older versions.
	for _, e := range entries {
		if e.value == nil {
			delete(n.live, string(e.key))
		} else {
			n.live[string(e.key)] = Entry{Value: cloneValue(e.value), Seq: e.seq}
		}
	}
	rec.tableNext++
	n.readNextTable()
}

func (n *Node) startWALRecovery() {
	rec := n.rec
	if rec == nil {
		panic(fmt.Sprintf("storage: node %d WAL recovery without state", n.id))
	}
	if len(rec.walFiles) == 0 {
		n.afterWALScan()
		return
	}
	n.readNextWAL()
}

func (n *Node) readNextWAL() {
	rec := n.rec
	if rec == nil {
		panic(fmt.Sprintf("storage: node %d readNextWAL without recovery state", n.id))
	}
	if rec.walNext >= len(rec.walFiles) {
		n.afterWALScan()
		return
	}
	f := rec.walFiles[rec.walNext]
	tag := n.issue(PhaseRecoverWAL, sim.IORead)
	n.env.Read(tag, f.name, 0, int64(f.size))
}

func (n *Node) handleRecoverWAL(ev sim.IOEvent) {
	rec := n.rec
	if rec == nil || rec.walNext >= len(rec.walFiles) {
		panic(fmt.Sprintf("storage: node %d WAL read without a pending segment", n.id))
	}
	f := rec.walFiles[rec.walNext]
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
		if rec.walNext != len(rec.walFiles)-1 {
			panic(fmt.Sprintf("storage: node %d WAL %s is corrupt at byte %d but is not the final segment: %s",
				n.id, f.name, scan.ValidEnd, scan.Reason))
		}
		seg.truncated = true
		seg.reason = scan.Reason
		f.validEnd = scan.ValidEnd
		rec.truncate = &f
		rec.rewrite = cloneValue(ev.Data[:scan.ValidEnd])
	}
	n.wals = append(n.wals, seg)
	rec.walNext++

	if rec.walNext < len(rec.walFiles) {
		n.readNextWAL()
		return
	}
	n.afterWALScan()
}

func (n *Node) afterWALScan() {
	rec := n.rec
	if rec == nil {
		panic(fmt.Sprintf("storage: node %d afterWALScan without recovery state", n.id))
	}
	if rec.truncate != nil {
		tag := n.issue(PhaseRecoverRewrite, sim.IOReplace)
		n.env.Replace(tag, rec.truncate.name, rec.rewrite)
		return
	}
	n.afterTruncation()
}

func (n *Node) handleRecoverRewrite(ev sim.IOEvent) {
	rec := n.rec
	if rec == nil || rec.truncate == nil {
		panic(fmt.Sprintf("storage: node %d rewrite completion without a truncation", n.id))
	}
	switch ev.Op {
	case sim.IOReplace:
		tag := n.issue(PhaseRecoverRewrite, sim.IOSync)
		n.env.SyncFile(tag, rec.truncate.name)
	case sim.IOSync:
		f := rec.truncate
		seg := n.findWAL(f.id)
		if seg == nil {
			panic(fmt.Sprintf("storage: node %d truncated unknown WAL segment %d", n.id, f.id))
		}
		reason := seg.reason
		seg.size = f.validEnd
		seg.validEnd = f.validEnd
		n.walTruncations++
		note := fmt.Sprintf("truncated %s at %d of %d: %s",
			f.name, f.validEnd, f.size, reason)
		if n.lastRecoveryNote == "" {
			n.lastRecoveryNote = note
		} else {
			n.lastRecoveryNote += "; " + note
		}
		rec.truncate = nil
		rec.rewrite = nil
		n.afterTruncation()
	default:
		panic(fmt.Sprintf("storage: node %d unexpected rewrite operation %s", n.id, ev.Op))
	}
}

// afterTruncation finalizes replay counters, reconciles allocation IDs with the
// listing, and either writes the fresh manifest or goes live.
func (n *Node) afterTruncation() {
	rec := n.rec
	if rec == nil {
		panic(fmt.Sprintf("storage: node %d afterTruncation without recovery state", n.id))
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
	if n.nextSSTID < rec.maxSSTID+1 {
		n.nextSSTID = rec.maxSSTID + 1
	}
	if n.nextWALID < rec.maxWALID+1 {
		n.nextWALID = rec.maxWALID + 1
	}
	if n.nextSSTID < 1 {
		n.nextSSTID = 1
	}
	if n.nextWALID < 1 {
		n.nextWALID = 1
	}

	if rec.needInitialManifest {
		m := manifestState{
			Generation:     1,
			LastFlushedSeq: 0,
			AppliedIndex:   n.appliedIndex,
			NextSSTID:      n.nextSSTID,
			NextWALID:      n.nextWALID,
		}
		data, err := encodeManifest(m, n.lim)
		if err != nil {
			panic(fmt.Sprintf("storage: node %d encoding initial manifest: %v", n.id, err))
		}
		rec.initialManifest = m
		rec.initialManifestData = data
		tag := n.issue(PhaseRecoverInitialManifestWrite, sim.IOReplace)
		n.env.Replace(tag, manifestFile, data)
		return
	}
	n.finishRecovery()
}

func (n *Node) handleRecoverInitialManifestWrite(sim.IOEvent) {
	rec := n.rec
	if rec == nil || rec.initialManifest.Generation == 0 {
		panic(fmt.Sprintf("storage: node %d initial manifest write without manifest state", n.id))
	}
	tag := n.issue(PhaseRecoverInitialManifestSync, sim.IOSync)
	n.env.SyncFile(tag, manifestFile)
}

func (n *Node) handleRecoverInitialManifestSync(sim.IOEvent) {
	rec := n.rec
	if rec == nil || rec.initialManifest.Generation == 0 {
		panic(fmt.Sprintf("storage: node %d initial manifest sync without manifest state", n.id))
	}
	n.manifestGeneration = rec.initialManifest.Generation
	n.manifestAppliedIndex = rec.initialManifest.AppliedIndex
	n.lastFlushedSeq = rec.initialManifest.LastFlushedSeq
	rec.needInitialManifest = false
	n.finishRecovery()
}

func (n *Node) finishRecovery() {
	if n.rec == nil {
		panic(fmt.Sprintf("storage: node %d finishRecovery without state", n.id))
	}
	n.currentWAL = 0
	n.currentWALSize = 0
	n.rec = nil
	if n.flushDue() {
		n.startFlush()
		return
	}
	n.recovering = false
	n.idle()
	n.processQueue()
}
