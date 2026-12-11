package storage

import (
	"fmt"
	"sort"
	"strconv"
	"strings"

	"raftkv/internal/sim"
)

const (
	// KindRequest carries an encoded Request from a client to a storage node.
	KindRequest = "storage.request"
	// KindResponse carries an encoded Response from a storage node to a client.
	KindResponse = "storage.response"
)

type walSegmentState struct {
	id        uint64
	size      int
	maxSeq    uint64
	validEnd  int
	truncated bool
	reason    string
}

type pendingRequest struct {
	from sim.NodeID
	req  Request
}

type inflightWrite struct {
	from      sim.NodeID
	req       Request
	seq       uint64
	segment   uint64
	recordLen int
}

// Node is the deterministic storage actor. A restart constructs a fresh Node;
// only the simulated disk survives.
type Node struct {
	env         sim.Env
	cfg         Config
	lim         limits
	id          sim.NodeID
	incarnation uint64

	recovering  bool
	phase       Phase
	phaseCounts []uint64
	nextTag     uint64
	expectedTag uint64
	expectedOp  string
	busy        bool

	nextBatchSeq       uint64
	lastAppliedSeq     uint64
	lastDurableSeq     uint64
	lastFlushedSeq     uint64
	appliedIndex       uint64
	manifestGeneration uint64
	nextSSTID          uint64
	nextWALID          uint64

	state *memtable
	live  map[string]Entry

	immutable            *memtable
	immutableMaxSeq      uint64
	immutableMaxApplied  uint64
	tables               []*tableState
	manifestAppliedIndex uint64
	pendingFlush         *flushState
	pendingCompact       *compactState
	flushes              uint64
	compactions          uint64

	currentWAL     uint64
	currentWALSize int
	wals           []walSegmentState
	unknownFiles   []string

	queue    []pendingRequest
	inflight *inflightWrite

	walTruncations   uint64
	lastRecoveryNote string

	rec *recoveryState
}

// NewFactory returns a sim.NodeFactory. Each boot creates a fresh Node and
// increments the incarnation counter; the simulated disk is the only state
// that survives a crash.
func NewFactory(cfg Config) sim.NodeFactory {
	cfg = normalizeConfig(cfg)
	if err := validateConfig(cfg); err != nil {
		panic(err)
	}
	lim := limitsFromConfig(cfg)
	var incarnation uint64
	return func(env sim.Env) sim.Node {
		incarnation++
		return &Node{
			env:          env,
			cfg:          cfg,
			lim:          lim,
			id:           env.ID(),
			incarnation:  incarnation,
			state:        newMemtable(),
			live:         make(map[string]Entry),
			nextBatchSeq: 1,
			nextSSTID:    1,
			nextWALID:    1,
			phaseCounts:  make([]uint64, int(phaseCount)),
		}
	}
}

func (n *Node) Start() {
	n.recovering = true
	tag := n.issue(PhaseRecoverList, sim.IOList)
	n.env.List(tag)
}

// issue enters phase p and returns the tag for the next disk operation.
func (n *Node) issue(p Phase, op string) uint64 {
	n.phase = p
	n.phaseCounts[int(p)]++
	n.nextTag++
	n.expectedTag = n.nextTag
	n.expectedOp = op
	return n.expectedTag
}

func (n *Node) idle() {
	n.phase = PhaseIdle
	n.expectedTag = 0
	n.expectedOp = ""
}

func (n *Node) HandleMessage(msg sim.Message) {
	if msg.Kind != KindRequest {
		return
	}
	req, err := DecodeRequest(msg.Payload)
	if err != nil {
		n.sendError(msg.From, 0, fmt.Errorf("malformed request: %w", err))
		return
	}
	n.handleRequest(msg.From, req)
}

func (n *Node) handleRequest(from sim.NodeID, req Request) {
	switch req.Kind {
	case RequestGet:
		if n.recovering {
			n.queue = append(n.queue, pendingRequest{from: from, req: req})
			return
		}
		n.respondGet(from, req)
	case RequestWrite:
		if n.recovering || n.busy {
			n.queue = append(n.queue, pendingRequest{from: from, req: req})
			return
		}
		n.startWrite(from, req)
	default:
		n.sendError(from, req.RequestID, fmt.Errorf("unknown request kind %d", req.Kind))
	}
}

func (n *Node) HandleTimer(sim.TimerEvent) {}

func (n *Node) HandleIO(ev sim.IOEvent) {
	if ev.Tag != n.expectedTag || ev.Op != n.expectedOp {
		panic(fmt.Sprintf("storage: node %d got %s tag=%d during %s, want %s tag=%d",
			n.id, ev.Op, ev.Tag, n.phase, n.expectedOp, n.expectedTag))
	}
	if ev.Err != nil {
		panic(fmt.Sprintf("storage: node %d %s tag=%d: %v", n.id, ev.Op, ev.Tag, ev.Err))
	}
	switch n.phase {
	case PhaseRecoverList:
		n.handleRecoverList(ev)
	case PhaseRecoverManifest:
		n.handleRecoverManifest(ev)
	case PhaseRecoverTable:
		n.handleRecoverTable(ev)
	case PhaseRecoverWAL:
		n.handleRecoverWAL(ev)
	case PhaseRecoverRewrite:
		n.handleRecoverRewrite(ev)
	case PhaseRecoverInitialManifestWrite:
		n.handleRecoverInitialManifestWrite(ev)
	case PhaseRecoverInitialManifestSync:
		n.handleRecoverInitialManifestSync(ev)
	case PhaseWALAppend:
		n.handleWALAppend(ev)
	case PhaseWALSync:
		n.handleWALSync(ev)
	case PhaseFlushWrite:
		n.handleFlushWrite(ev)
	case PhaseFlushSync:
		n.handleFlushSync(ev)
	case PhaseFlushManifestWrite:
		n.handleFlushManifestWrite(ev)
	case PhaseFlushManifestSync:
		n.handleFlushManifestSync(ev)
	case PhaseCompactWrite:
		n.handleCompactWrite(ev)
	case PhaseCompactSync:
		n.handleCompactSync(ev)
	case PhaseCompactManifestWrite:
		n.handleCompactManifestWrite(ev)
	case PhaseCompactManifestSync:
		n.handleCompactManifestSync(ev)
	default:
		panic(fmt.Sprintf("storage: node %d received I/O in phase %s", n.id, n.phase))
	}
}

func (n *Node) handleWALAppend(ev sim.IOEvent) {
	if n.inflight == nil {
		panic(fmt.Sprintf("storage: node %d append completion without a write", n.id))
	}
	seg := n.findWAL(n.inflight.segment)
	if seg == nil {
		panic(fmt.Sprintf("storage: node %d append for unknown segment %d", n.id, n.inflight.segment))
	}
	seg.size += n.inflight.recordLen
	seg.validEnd = seg.size
	if n.inflight.seq > seg.maxSeq {
		seg.maxSeq = n.inflight.seq
	}
	n.currentWALSize = seg.size

	tag := n.issue(PhaseWALSync, sim.IOSync)
	n.env.SyncFile(tag, walSegmentName(n.inflight.segment))
}

func (n *Node) handleWALSync(ev sim.IOEvent) {
	if n.inflight == nil {
		panic(fmt.Sprintf("storage: node %d sync completion without a write", n.id))
	}
	w := n.inflight
	n.applyOps(w.seq, w.req.Ops)
	if w.req.AppliedIndex != 0 {
		n.appliedIndex = w.req.AppliedIndex
	}
	n.lastAppliedSeq = w.seq
	n.lastDurableSeq = w.seq
	if n.cfg.OnDurable != nil {
		n.cfg.OnDurable(cloneBatch(Batch{AppliedIndex: w.req.AppliedIndex, Ops: w.req.Ops}))
	}
	n.sendResponse(w.from, Response{
		Kind:         ResponseWrite,
		RequestID:    w.req.RequestID,
		BatchSeq:     w.seq,
		AppliedIndex: n.appliedIndex,
	})
	n.inflight = nil
	if n.flushDue() {
		n.startFlush()
		return
	}
	n.busy = false
	n.idle()
	n.processQueue()
}

func (n *Node) applyOps(seq uint64, ops []Op) {
	for _, op := range ops {
		switch op.Kind {
		case OpPut:
			value := op.Value
			if value == nil {
				value = make([]byte, 0)
			}
			n.state.upsert(op.Key, value, seq)
			n.live[string(op.Key)] = Entry{Value: cloneValue(value), Seq: seq}
		case OpDelete:
			n.state.upsert(op.Key, nil, seq)
			delete(n.live, string(op.Key))
		default:
			panic(fmt.Sprintf("storage: node %d applying unknown op kind %d", n.id, op.Kind))
		}
	}
}

func (n *Node) respondGet(from sim.NodeID, req Request) {
	resp := Response{
		Kind:         ResponseGet,
		RequestID:    req.RequestID,
		AppliedIndex: n.appliedIndex,
	}
	if e, ok := n.lookup(req.Key); ok && e.value != nil {
		resp.Found = true
		resp.Value = cloneValue(e.value)
		resp.BatchSeq = e.seq
	}
	n.sendResponse(from, resp)
}

// lookup resolves a key newest-to-oldest: active memtable, immutable memtable,
// then live SSTables descending by table ID. A tombstone is returned as a
// found entry so the caller can distinguish it from a missing key.
func (n *Node) lookup(key []byte) (memEntry, bool) {
	if e, ok := n.state.get(key); ok {
		return e, true
	}
	if n.immutable != nil {
		if e, ok := n.immutable.get(key); ok {
			return e, true
		}
	}
	for i := len(n.tables) - 1; i >= 0; i-- {
		if e, ok := tableGet(n.tables[i], key); ok {
			return e, true
		}
	}
	return memEntry{}, false
}

func (n *Node) startWrite(from sim.NodeID, req Request) {
	if err := n.validateWrite(req); err != nil {
		n.sendError(from, req.RequestID, err)
		return
	}
	seq := n.nextBatchSeq
	record, err := encodeWALRecord(seq, Batch{AppliedIndex: req.AppliedIndex, Ops: req.Ops}, n.lim)
	if err != nil {
		n.sendError(from, req.RequestID, err)
		return
	}
	n.nextBatchSeq++

	// Start a fresh segment when there is none or the record would exceed the
	// target. A single record larger than the target is allowed in a fresh
	// segment.
	if n.currentWAL == 0 ||
		(n.currentWALSize > 0 && n.currentWALSize+len(record) > n.cfg.WALSegmentBytes) {
		id := n.nextWALID
		n.nextWALID++
		n.currentWAL = id
		n.currentWALSize = 0
		n.wals = append(n.wals, walSegmentState{id: id})
	}

	n.inflight = &inflightWrite{
		from:      from,
		req:       req,
		seq:       seq,
		segment:   n.currentWAL,
		recordLen: len(record),
	}
	n.busy = true
	tag := n.issue(PhaseWALAppend, sim.IOAppend)
	n.env.Append(tag, walSegmentName(n.currentWAL), record)
}

func (n *Node) validateWrite(req Request) error {
	if req.Kind != RequestWrite {
		return fmt.Errorf("request kind %s is not a write", requestKindName(req.Kind))
	}
	batch := Batch{AppliedIndex: req.AppliedIndex, Ops: req.Ops}
	if err := validateBatch(batch, n.lim); err != nil {
		return err
	}
	if req.AppliedIndex != 0 && req.AppliedIndex <= n.appliedIndex {
		return fmt.Errorf("applied index %d is not greater than durable index %d",
			req.AppliedIndex, n.appliedIndex)
	}
	return nil
}

func (n *Node) processQueue() {
	if n.recovering {
		return
	}
	for !n.busy && len(n.queue) > 0 {
		p := n.queue[0]
		n.queue = n.queue[1:]
		if p.req.Kind == RequestGet {
			n.respondGet(p.from, p.req)
			continue
		}
		if err := n.validateWrite(p.req); err != nil {
			n.sendError(p.from, p.req.RequestID, err)
			continue
		}
		n.startWrite(p.from, p.req)
		return
	}
}

func (n *Node) sendResponse(to sim.NodeID, resp Response) {
	payload, err := EncodeResponse(resp)
	if err != nil {
		panic(fmt.Sprintf("storage: node %d encoding response: %v", n.id, err))
	}
	n.env.Send(to, KindResponse, payload)
}

func (n *Node) sendError(to sim.NodeID, requestID uint64, err error) {
	text := "storage: " + err.Error()
	if len(text) > maxErrorBytes {
		text = text[:maxErrorBytes]
	}
	n.sendResponse(to, Response{
		Kind:         ResponseError,
		RequestID:    requestID,
		AppliedIndex: n.appliedIndex,
		Err:          text,
	})
}

func (n *Node) findWAL(id uint64) *walSegmentState {
	for i := range n.wals {
		if n.wals[i].id == id {
			return &n.wals[i]
		}
	}
	return nil
}

func requestKindName(k RequestKind) string {
	switch k {
	case RequestGet:
		return "get"
	case RequestWrite:
		return "write"
	default:
		return "kind(" + strconv.Itoa(int(k)) + ")"
	}
}

// View returns a copy of the node's observable state. It never consumes
// randomness and never exposes internal slices.
func (n *Node) View() View {
	return n.view(true)
}

// Summary returns the scalar fields of View without copying the logical KV,
// tables, or WAL lists. Embedded actors call it when they only need counters.
func (n *Node) Summary() View {
	return n.view(false)
}

// MetadataView returns the metadata fields plus the table and WAL lists without
// copying the logical KV map. Storage metadata and checksum invariants use it
// on every simulator step, so avoiding the KV deep copy keeps large histories
// tractable.
func (n *Node) MetadataView() View {
	v := n.view(false)
	v.Tables = make([]TableInfo, len(n.tables))
	for i, t := range n.tables {
		v.Tables[i] = cloneTableInfo(t.info)
		v.TombstoneCount += int(t.info.TombstoneCount)
	}
	v.WAL = make([]WALInfo, len(n.wals))
	for i, w := range n.wals {
		v.WAL[i] = WALInfo{
			ID:          w.id,
			Size:        uint64(w.size),
			MaxBatchSeq: w.maxSeq,
			ValidEnd:    uint64(w.validEnd),
			Truncated:   w.truncated,
			Reason:      w.reason,
		}
	}
	return v
}

func (n *Node) view(full bool) View {
	tombstones := n.state.tombstoneCount()
	immEntries, immBytes := 0, 0
	if n.immutable != nil {
		immEntries = n.immutable.entryCount()
		immBytes = n.immutable.sizeBytes()
		tombstones += n.immutable.tombstoneCount()
	}
	v := View{
		ID:                 n.id,
		Incarnation:        n.incarnation,
		Recovering:         n.recovering,
		Phase:              n.phase,
		Busy:               n.busy,
		Inflight:           n.inflight != nil,
		QueueDepth:         len(n.queue),
		NextBatchSeq:       n.nextBatchSeq,
		LastAppliedSeq:     n.lastAppliedSeq,
		LastDurableSeq:     n.lastDurableSeq,
		LastFlushedSeq:     n.lastFlushedSeq,
		AppliedIndex:       n.appliedIndex,
		ManifestGeneration: n.manifestGeneration,
		NextSSTID:          n.nextSSTID,
		NextWALID:          n.nextWALID,
		ActiveEntries:      n.state.entryCount(),
		ActiveBytes:        n.state.sizeBytes(),
		ImmutableEntries:   immEntries,
		ImmutableBytes:     immBytes,
		TombstoneCount:     tombstones,
		Flushes:            n.flushes,
		Compactions:        n.compactions,
		WALTruncations:     n.walTruncations,
		LastRecoveryNote:   n.lastRecoveryNote,
	}
	if !full {
		return v
	}
	v.KV = make(map[string]Entry, len(n.live))
	v.PhaseCounts = append([]uint64(nil), n.phaseCounts...)
	v.UnknownFiles = append([]string(nil), n.unknownFiles...)
	for k, e := range n.live {
		v.KV[k] = cloneEntry(e)
	}
	v.Tables = make([]TableInfo, len(n.tables))
	for i, t := range n.tables {
		v.Tables[i] = cloneTableInfo(t.info)
		tombstones += int(t.info.TombstoneCount)
	}
	v.TombstoneCount = tombstones
	v.WAL = make([]WALInfo, len(n.wals))
	for i, w := range n.wals {
		v.WAL[i] = WALInfo{
			ID:          w.id,
			Size:        uint64(w.size),
			MaxBatchSeq: w.maxSeq,
			ValidEnd:    uint64(w.validEnd),
			Truncated:   w.truncated,
			Reason:      w.reason,
		}
	}
	return v
}

type listedFile struct {
	name string
	size int
}

// parseList parses the simulator's name\tlength\n listing.
func parseList(data []byte) ([]listedFile, error) {
	if len(data) == 0 {
		return nil, nil
	}
	text := string(data)
	if !strings.HasSuffix(text, "\n") {
		return nil, fmt.Errorf("file list does not end with a newline")
	}
	lines := strings.Split(text[:len(text)-1], "\n")
	seen := make(map[string]bool, len(lines))
	out := make([]listedFile, 0, len(lines))
	for i, line := range lines {
		if line == "" {
			return nil, fmt.Errorf("file list line %d is empty", i+1)
		}
		tab := strings.IndexByte(line, '\t')
		if tab <= 0 || strings.IndexByte(line[tab+1:], '\t') >= 0 {
			return nil, fmt.Errorf("file list line %d is malformed", i+1)
		}
		name := line[:tab]
		size, err := strconv.ParseInt(line[tab+1:], 10, 64)
		if err != nil || size < 0 {
			return nil, fmt.Errorf("file list line %d has invalid size %q", i+1, line[tab+1:])
		}
		if seen[name] {
			return nil, fmt.Errorf("file list has duplicate %q", name)
		}
		seen[name] = true
		out = append(out, listedFile{name: name, size: int(size)})
	}
	return out, nil
}

func sortUnknownFiles(names []string) []string {
	out := append([]string(nil), names...)
	sort.Strings(out)
	return out
}
