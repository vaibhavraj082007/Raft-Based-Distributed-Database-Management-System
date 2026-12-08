package scenarios

import (
	"bytes"
	"fmt"
	"sort"
	"strings"

	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// Stage 3C storage chaos scenario.
const (
	StorageScenario    = "storage"
	StorageNodeID      = sim.NodeID(1)
	StorageClientID    = sim.NodeID(2)
	StorageChaosStart  = sim.Tick(20)
	StorageChaosEnd    = sim.Tick(220)
	StorageWriteStop   = sim.Tick(290)
	StorageFinalize    = sim.Tick(300)
	StorageClientStop  = sim.Tick(380)
	StorageFinalCheck  = sim.Tick(390)
	DefaultStorageEnd  = sim.Tick(400)
	storageKeyCount    = 32
	storageRequestTag  = uint64(1)
	storageMaxBatchOps = 4
)

// NewStorage builds the two-node storage scenario: one storage node with small
// flush/compaction thresholds and one deterministic client/oracle actor.
func NewStorage(cfg sim.Config, end sim.Tick) (*sim.Sim, error) {
	if end < 0 {
		return nil, fmt.Errorf("scenarios: storage end tick must be >= 0, got %d", end)
	}
	if cfg.Scenario == "" {
		cfg.Scenario = StorageScenario
	}

	s, err := sim.New(cfg)
	if err != nil {
		return nil, err
	}

	oracle := storage.NewOracle()
	reads := &storageReadState{}
	progress := &storageProgress{}
	if err := s.AddNode(StorageNodeID, storage.NewFactory(storage.Config{
		FlushEntries:        2,
		FlushBytes:          256,
		WALSegmentBytes:     256,
		CompactionThreshold: 2,
	})); err != nil {
		return nil, err
	}
	if err := s.AddNode(StorageClientID, newStorageClientFactory(oracle, reads, progress)); err != nil {
		return nil, err
	}

	s.RegisterInvariant(storage.NewMetadataInvariant(StorageNodeID))
	s.RegisterInvariant(storage.NewChecksumsInvariant(StorageNodeID))
	s.RegisterInvariant(storage.NewOracleInvariant(StorageNodeID, oracle))
	s.RegisterInvariant(storage.NewTombstoneInvariant(StorageNodeID, oracle))
	s.RegisterInvariant(storage.NewReadInvariant(reads))
	s.RegisterInvariant(sim.NewInvariant("storage.progress", progress.Check))

	if err := s.Start(); err != nil {
		return nil, err
	}
	if err := ScheduleStorageChaos(s, StorageChaosEnd); err != nil {
		return nil, err
	}
	if err := s.ScheduleFunc(StorageFinalize, "finalize", finalizeStorage); err != nil {
		return nil, err
	}
	if err := s.ScheduleFunc(StorageFinalCheck, "verify", func(s *sim.Sim) error {
		return verifyStorage(s, progress)
	}); err != nil {
		return nil, err
	}
	return s, nil
}

// ScheduleStorageChaos schedules the phase-aware crash driver. The driver never
// schedules another action at or after chaosEnd.
func ScheduleStorageChaos(s *sim.Sim, chaosEnd sim.Tick) error {
	if chaosEnd < 0 {
		return fmt.Errorf("scenarios: storage chaos end must be >= 0, got %d", chaosEnd)
	}
	if chaosEnd > StorageChaosStart {
		if err := s.ScheduleFunc(StorageChaosStart, "chaos", func(s *sim.Sim) error {
			return runStorageChaos(s, chaosEnd)
		}); err != nil {
			return err
		}
		// The last random crash may land just before chaosEnd. Make sure the
		// chaos phase itself ends with the storage running again so the client
		// can use the final write window.
		if err := s.ScheduleFunc(chaosEnd, "chaos-restart", restartStorageIfDown); err != nil {
			return err
		}
	}
	return nil
}

func restartStorageIfDown(s *sim.Sim) error {
	if s.IsUp(StorageNodeID) {
		return nil
	}
	if err := s.Restart(StorageNodeID); err != nil {
		return err
	}
	if client := storageClientNode(s); client != nil {
		client.OnRestart()
	}
	return nil
}

func runStorageChaos(s *sim.Sim, chaosEnd sim.Tick) error {
	if err := storageChaosAction(s); err != nil {
		return err
	}
	next := s.Now() + sim.Tick(s.IntRange(10, 25))
	if next >= chaosEnd {
		return nil
	}
	return s.ScheduleFunc(next, "chaos", func(s *sim.Sim) error {
		return runStorageChaos(s, chaosEnd)
	})
}

func storageChaosAction(s *sim.Sim) error {
	client := storageClientNode(s)
	if !s.IsUp(StorageNodeID) {
		if err := s.Restart(StorageNodeID); err != nil {
			return err
		}
		if client != nil {
			client.OnRestart()
		}
		return nil
	}

	view, ok := storageView(s)
	if !ok {
		return nil
	}
	permille := 150
	switch {
	case isStorageMutationPhase(view.Phase):
		permille = 800
	case isStorageRecoveryPhase(view.Phase):
		permille = 300
	}
	if !s.Chance(permille) {
		return nil
	}
	if client != nil {
		client.OnCrash(view.Phase)
	}
	return s.Crash(StorageNodeID)
}

func isStorageMutationPhase(p storage.Phase) bool {
	return p >= storage.PhaseWALAppend && p <= storage.PhaseCompactManifestSync
}

func isStorageRecoveryPhase(p storage.Phase) bool {
	return p >= storage.PhaseRecoverList && p <= storage.PhaseRecoverInitialManifestSync
}

func finalizeStorage(s *sim.Sim) error {
	s.HealAll()
	if err := s.SetDropPermille(0); err != nil {
		return err
	}
	if err := s.SetLatency(1, 3); err != nil {
		return err
	}
	if !s.IsUp(StorageNodeID) {
		if err := s.Restart(StorageNodeID); err != nil {
			return err
		}
		if client := storageClientNode(s); client != nil {
			client.OnRestart()
		}
	}
	return nil
}

func verifyStorage(s *sim.Sim, progress *storageProgress) error {
	if !s.IsUp(StorageNodeID) {
		return fmt.Errorf("storage final check: node %d is down", StorageNodeID)
	}
	v, ok := storageView(s)
	if !ok {
		return fmt.Errorf("storage final check: node %d has no view", StorageNodeID)
	}
	if v.Recovering {
		return fmt.Errorf("storage final check: node %d is still recovering in phase %s", v.ID, v.Phase)
	}
	if v.Busy || v.Phase != storage.PhaseIdle || v.Inflight || v.QueueDepth != 0 {
		return fmt.Errorf("storage final check: node %d is not idle (busy=%t phase=%s inflight=%t queued=%d)",
			v.ID, v.Busy, v.Phase, v.Inflight, v.QueueDepth)
	}
	if v.Flushes < 1 && progress.maxFlushes < 1 {
		return fmt.Errorf("storage final check: no flush occurred")
	}
	if v.Compactions < 1 && progress.maxCompactions < 1 {
		return fmt.Errorf("storage final check: no compaction occurred (flushes=%d tables=%d seq=%d/%d)",
			progress.maxFlushes, len(v.Tables), v.LastFlushedSeq, v.LastAppliedSeq)
	}
	if v.ManifestGeneration < 2 {
		return fmt.Errorf("storage final check: manifest generation %d did not advance", v.ManifestGeneration)
	}
	if v.LastDurableSeq < v.LastAppliedSeq || v.LastAppliedSeq < v.LastFlushedSeq {
		return fmt.Errorf("storage final check: sequence watermark is inconsistent durable=%d applied=%d flushed=%d",
			v.LastDurableSeq, v.LastAppliedSeq, v.LastFlushedSeq)
	}

	client := storageClientNode(s)
	if client == nil {
		return fmt.Errorf("storage final check: client node %d is down", StorageClientID)
	}
	if err := client.CheckFinal(); err != nil {
		return fmt.Errorf("storage final check: %w", err)
	}
	if err := client.oracle.Check(v); err != nil {
		return fmt.Errorf("storage final check: %w", err)
	}
	return nil
}

// storageReadState collects the client's first read/protocol error so the
// per-step storage.reads invariant can report it. There is no concurrency: all
// callbacks run on the simulator goroutine.
type storageReadState struct {
	err error
}

func (r *storageReadState) fail(err error) {
	if r.err == nil && err != nil {
		r.err = err
	}
}

func (r *storageReadState) CheckRead() error { return r.err }

// storageProgress tracks counters that reset when the storage node restarts,
// so the final check can prove a flush and a compaction occurred somewhere in
// the run rather than only in the final incarnation.
type storageProgress struct {
	maxFlushes     uint64
	maxCompactions uint64
}

func (p *storageProgress) Check(s *sim.Sim) error {
	v, ok := storageView(s)
	if !ok || v.Recovering {
		return nil
	}
	if v.Flushes > p.maxFlushes {
		p.maxFlushes = v.Flushes
	}
	if v.Compactions > p.maxCompactions {
		p.maxCompactions = v.Compactions
	}
	return nil
}

type storageRequest struct {
	kind       storage.RequestKind
	id         uint64
	key        string
	batch      storage.Batch
	expected   storage.WorldValue
	probe      bool
	probeIndex int
}

type storageProbe struct {
	writeID        uint64
	keys           []string
	base           []storage.WorldValue
	post           []storage.WorldValue
	next           int
	distinguishing int
	appliedVotes   int
	baseVotes      int
}

type storageClient struct {
	env            sim.Env
	oracle         *storage.Oracle
	reads          *storageReadState
	progress       *storageProgress
	reqSeq         uint64
	writeSeq       uint64
	writeKeyCursor int
	storageUp      bool

	haveTimer bool
	timer     sim.TimerID

	current     *storageRequest
	uncertain   bool
	uncertainID uint64
	uncertainBt storage.Batch
	probe       *storageProbe
	resolved    map[uint64]bool

	sent    uint64
	acked   uint64
	gets    uint64
	probes  uint64
	crashes uint64

	crashPhases map[string]uint64
}

func newStorageClientFactory(oracle *storage.Oracle, reads *storageReadState, progress *storageProgress) sim.NodeFactory {
	if oracle == nil || reads == nil || progress == nil {
		panic("scenarios: storage client requires an oracle, read state, and progress tracker")
	}
	return func(env sim.Env) sim.Node {
		return &storageClient{
			env:         env,
			oracle:      oracle,
			reads:       reads,
			progress:    progress,
			storageUp:   true,
			resolved:    make(map[uint64]bool),
			crashPhases: make(map[string]uint64),
		}
	}
}

func (c *storageClient) Start() {
	c.scheduleNext(5)
}

func (c *storageClient) HandleIO(sim.IOEvent) {}

func (c *storageClient) HandleMessage(msg sim.Message) {
	if msg.Kind != storage.KindResponse {
		return
	}
	resp, err := storage.DecodeResponse(msg.Payload)
	if err != nil {
		c.fail(fmt.Errorf("decoding response: %w", err))
		return
	}
	if c.current != nil && resp.RequestID == c.current.id {
		c.handleCurrent(resp)
		return
	}
	if resp.Kind == storage.ResponseWrite {
		c.handleLateWriteAck(resp)
		return
	}
	// A discarded read's stale response is harmless.
}

func (c *storageClient) HandleTimer(ev sim.TimerEvent) {
	if ev.Tag != storageRequestTag || !c.haveTimer || ev.ID != c.timer {
		return
	}
	c.haveTimer = false
	if c.env.Now() >= StorageClientStop {
		return
	}
	if !c.storageUp || c.current != nil || c.uncertain {
		return
	}
	c.sendRequest()
}

func (c *storageClient) scheduleNext(delay sim.Tick) {
	if c.haveTimer {
		c.env.CancelTimer(c.timer)
		c.haveTimer = false
	}
	if c.env.Now()+delay >= StorageClientStop {
		return
	}
	c.timer = c.env.After(delay, storageRequestTag)
	c.haveTimer = true
}

func (c *storageClient) cancelTimer() {
	if c.haveTimer {
		c.env.CancelTimer(c.timer)
		c.haveTimer = false
	}
}

func (c *storageClient) sendRequest() {
	if c.env.Now() >= StorageClientStop || !c.storageUp || c.current != nil || c.uncertain {
		return
	}
	c.reqSeq++
	req := storage.Request{RequestID: c.reqSeq}
	cur := &storageRequest{id: c.reqSeq}

	switch {
	case c.env.Now() >= StorageWriteStop:
		key := storageKey(c.env.IntRange(0, storageKeyCount-1))
		req.Kind = storage.RequestGet
		req.Key = []byte(key)
		cur.kind = storage.RequestGet
		cur.key = key
		cur.expected = c.oracle.Value(key)
	case c.env.Intn(100) < 15:
		key := storageKey(c.env.IntRange(0, storageKeyCount-1))
		req.Kind = storage.RequestGet
		req.Key = []byte(key)
		cur.kind = storage.RequestGet
		cur.key = key
		cur.expected = c.oracle.Value(key)
	case c.env.Intn(100) < 30:
		batch := storage.Batch{
			AppliedIndex: 0,
			Ops:          []storage.Op{{Kind: storage.OpDelete, Key: []byte(c.nextWriteKey())}},
		}
		c.writeSeq++
		batch.AppliedIndex = c.writeSeq
		req.Kind = storage.RequestWrite
		req.AppliedIndex = batch.AppliedIndex
		req.Ops = batch.Ops
		cur.kind = storage.RequestWrite
		cur.batch = batch
	default:
		batch := c.buildPutBatch()
		req.Kind = storage.RequestWrite
		req.AppliedIndex = batch.AppliedIndex
		req.Ops = batch.Ops
		cur.kind = storage.RequestWrite
		cur.batch = batch
	}

	payload, err := storage.EncodeRequest(req)
	if err != nil {
		c.fail(fmt.Errorf("encoding request %d: %w", req.RequestID, err))
		return
	}
	if cur.kind == storage.RequestWrite {
		// The engine may apply the batch as soon as its WAL sync completes,
		// before the acknowledgement reaches the client. Treat every in-flight
		// write as a possible world until the ack clears the uncertainty.
		if err := c.oracle.BeginUncertain(cur.batch); err != nil {
			c.fail(err)
			return
		}
	}
	c.current = cur
	c.sent++
	c.env.Send(StorageNodeID, storage.KindRequest, payload)
}

func (c *storageClient) buildPutBatch() storage.Batch {
	c.writeSeq++
	seq := c.writeSeq
	nops := 1
	// Once chaos ends the run must reach a committed compaction before the
	// final check. A fresh-key multi-op batch on every write guarantees that a
	// recovered multi-table state flushes (and therefore compacts) promptly,
	// without relying on random key reuse.
	finalWindow := c.env.Now() >= StorageChaosEnd
	switch {
	case finalWindow:
		nops = 3
	case c.env.Intn(100) < 10:
		nops = 2 + c.env.Intn(storageMaxBatchOps-1)
	}
	ops := make([]storage.Op, 0, nops)
	if nops == 1 {
		key := c.nextWriteKey()
		ops = append(ops, storage.Op{Kind: storage.OpPut, Key: []byte(key), Value: storageValue(seq, 0)})
	} else {
		key := c.nextWriteKey()
		other := c.nextWriteKey()
		ops = append(ops,
			storage.Op{Kind: storage.OpPut, Key: []byte(key), Value: storageValue(seq, 0)},
			storage.Op{Kind: storage.OpDelete, Key: []byte(other)},
		)
		for i := 2; i < nops; i++ {
			k := c.nextWriteKey()
			if finalWindow || c.env.Intn(100) < 65 {
				ops = append(ops, storage.Op{Kind: storage.OpPut, Key: []byte(k), Value: storageValue(seq, i)})
			} else {
				ops = append(ops, storage.Op{Kind: storage.OpDelete, Key: []byte(k)})
			}
		}
	}
	return storage.Batch{AppliedIndex: seq, Ops: ops}
}

// nextWriteKey rotates through the key space. Rotating write keys prevents a
// short final window from repeatedly overwriting the same memtable entry and
// thereby missing the flush that drives compaction.
func (c *storageClient) nextWriteKey() string {
	key := storageKey(c.writeKeyCursor % storageKeyCount)
	c.writeKeyCursor++
	return key
}

func (c *storageClient) handleCurrent(resp storage.Response) {
	cur := c.current
	if resp.Kind == storage.ResponseError {
		if cur.kind == storage.RequestWrite && c.oracle.HasUncertainty() {
			if err := c.oracle.Resolve(false); err != nil {
				c.fail(err)
				return
			}
		}
		c.fail(fmt.Errorf("request %d failed: %s", resp.RequestID, resp.Err))
		return
	}
	if cur.probe {
		c.handleProbeResponse(cur, resp)
		return
	}
	switch cur.kind {
	case storage.RequestWrite:
		if resp.Kind != storage.ResponseWrite {
			c.fail(fmt.Errorf("write request %d got response kind %d", resp.RequestID, resp.Kind))
			return
		}
		if resp.AppliedIndex != cur.batch.AppliedIndex {
			c.fail(fmt.Errorf("write %d applied index %d, want %d",
				resp.RequestID, resp.AppliedIndex, cur.batch.AppliedIndex))
			return
		}
		if err := c.oracle.Ack(cur.batch); err != nil {
			c.fail(err)
			return
		}
		c.resolved[cur.id] = true
		c.acked++
		c.current = nil
		c.scheduleNext(sim.Tick(c.env.IntRange(5, 12)))
	case storage.RequestGet:
		if resp.Kind != storage.ResponseGet {
			c.fail(fmt.Errorf("get request %d got response kind %d", resp.RequestID, resp.Kind))
			return
		}
		c.gets++
		if resp.Found != cur.expected.Found || !bytes.Equal(resp.Value, cur.expected.Value) {
			c.fail(fmt.Errorf("get %q returned found=%t value=%q, want found=%t value=%q",
				cur.key, resp.Found, resp.Value, cur.expected.Found, cur.expected.Value))
			return
		}
		c.current = nil
		c.scheduleNext(sim.Tick(c.env.IntRange(5, 12)))
	default:
		c.fail(fmt.Errorf("request %d has unknown kind %d", resp.RequestID, cur.kind))
	}
}

func (c *storageClient) handleLateWriteAck(resp storage.Response) {
	if c.uncertain && resp.RequestID == c.uncertainID {
		if resp.Kind != storage.ResponseWrite {
			c.fail(fmt.Errorf("uncertain write %d got response kind %d", resp.RequestID, resp.Kind))
			return
		}
		if resp.AppliedIndex != c.uncertainBt.AppliedIndex {
			c.fail(fmt.Errorf("late write ack %d applied index %d, want %d",
				resp.RequestID, resp.AppliedIndex, c.uncertainBt.AppliedIndex))
			return
		}
		if err := c.oracle.Ack(c.uncertainBt); err != nil {
			c.fail(err)
			return
		}
		c.resolved[c.uncertainID] = true
		c.acked++
		c.uncertain = false
		c.probe = nil
		c.current = nil
		c.scheduleNext(sim.Tick(c.env.IntRange(5, 12)))
		return
	}
	if applied, ok := c.resolved[resp.RequestID]; ok {
		if !applied {
			c.fail(fmt.Errorf("late acknowledgement for write %d contradicts its not-applied resolution",
				resp.RequestID))
		}
		return
	}
	c.fail(fmt.Errorf("acknowledgement for unknown write %d", resp.RequestID))
}

func (c *storageClient) OnCrash(phase storage.Phase) {
	c.crashes++
	c.crashPhases[phase.String()]++
	c.storageUp = false
	c.cancelTimer()

	if c.current != nil && c.current.kind == storage.RequestWrite && !c.current.probe && !c.uncertain {
		if !c.oracle.HasUncertainty() {
			if err := c.oracle.BeginUncertain(c.current.batch); err != nil {
				c.fail(err)
			}
		}
		c.uncertain = true
		c.uncertainID = c.current.id
		c.uncertainBt = c.current.batch
	}
	c.current = nil
	if c.probe != nil {
		c.probe.next = 0
		c.probe.appliedVotes = 0
		c.probe.baseVotes = 0
	}
}

func (c *storageClient) OnRestart() {
	c.storageUp = true
	if c.uncertain {
		c.beginProbing()
		return
	}
	if c.current == nil {
		c.scheduleNext(sim.Tick(c.env.IntRange(1, 3)))
	}
}

func (c *storageClient) beginProbing() {
	if !c.uncertain {
		return
	}
	c.probe = &storageProbe{writeID: c.uncertainID}
	seen := make(map[string]bool)
	for _, op := range c.uncertainBt.Ops {
		key := string(op.Key)
		if seen[key] {
			continue
		}
		seen[key] = true
		base := c.oracle.PossibleValue(key, false)
		post := c.oracle.PossibleValue(key, true)
		c.probe.keys = append(c.probe.keys, key)
		c.probe.base = append(c.probe.base, base)
		c.probe.post = append(c.probe.post, post)
		if !sameWorldValue(base, post) {
			c.probe.distinguishing++
		}
	}
	if len(c.probe.keys) == 0 {
		c.resolveUncertain(false, false)
		return
	}
	c.sendNextProbe()
}

func (c *storageClient) sendNextProbe() {
	if !c.uncertain || c.probe == nil || !c.storageUp {
		return
	}
	if c.probe.next >= len(c.probe.keys) {
		c.finishProbe()
		return
	}
	i := c.probe.next
	c.reqSeq++
	req := storage.Request{
		Kind:      storage.RequestGet,
		RequestID: c.reqSeq,
		Key:       []byte(c.probe.keys[i]),
	}
	payload, err := storage.EncodeRequest(req)
	if err != nil {
		c.fail(fmt.Errorf("encoding probe %d: %w", req.RequestID, err))
		return
	}
	c.current = &storageRequest{
		kind:       storage.RequestGet,
		id:         req.RequestID,
		key:        c.probe.keys[i],
		expected:   c.probe.base[i],
		probe:      true,
		probeIndex: i,
	}
	c.probes++
	c.env.Send(StorageNodeID, storage.KindRequest, payload)
}

func (c *storageClient) handleProbeResponse(cur *storageRequest, resp storage.Response) {
	if resp.Kind != storage.ResponseGet {
		c.fail(fmt.Errorf("probe %d got response kind %d", resp.RequestID, resp.Kind))
		return
	}
	i := cur.probeIndex
	if i < 0 || i >= len(c.probe.keys) {
		c.fail(fmt.Errorf("probe response %d has invalid key index %d", resp.RequestID, i))
		return
	}
	got := storage.WorldValue{Found: resp.Found, Value: resp.Value}
	base := c.probe.base[i]
	post := c.probe.post[i]
	matchesBase := sameWorldValue(base, got)
	matchesPost := sameWorldValue(post, got)
	if !matchesBase && !matchesPost {
		c.fail(fmt.Errorf("probe key %q returned found=%t value=%q, matching neither possible world",
			cur.key, resp.Found, resp.Value))
		return
	}
	if !sameWorldValue(base, post) {
		if matchesBase {
			c.probe.baseVotes++
		} else {
			c.probe.appliedVotes++
		}
	}
	c.current = nil
	c.probe.next++
	c.sendNextProbe()
}

func (c *storageClient) finishProbe() {
	p := c.probe
	if p == nil {
		return
	}
	switch {
	case p.distinguishing == 0:
		c.resolveUncertain(false, false)
	case p.appliedVotes == p.distinguishing:
		c.resolveUncertain(true, false)
	case p.baseVotes == p.distinguishing:
		c.resolveUncertain(false, false)
	default:
		c.fail(fmt.Errorf("uncertain batch %d is partially applied: %d applied keys, %d base keys, %d distinguishing keys",
			p.writeID, p.appliedVotes, p.baseVotes, p.distinguishing))
	}
}

func (c *storageClient) resolveUncertain(applied, viaAck bool) {
	id := c.uncertainID
	if viaAck {
		if err := c.oracle.Ack(c.uncertainBt); err != nil {
			c.fail(err)
			return
		}
	} else if err := c.oracle.Resolve(applied); err != nil {
		c.fail(err)
		return
	}
	c.resolved[id] = applied
	c.uncertain = false
	c.probe = nil
	c.current = nil
	if c.storageUp {
		c.scheduleNext(sim.Tick(c.env.IntRange(5, 12)))
	}
}

func (c *storageClient) fail(err error) {
	c.reads.fail(fmt.Errorf("client: %w", err))
}

func (c *storageClient) CheckFinal() error {
	if !c.storageUp {
		return fmt.Errorf("client still believes storage is down")
	}
	if c.uncertain || c.oracle.HasUncertainty() {
		return fmt.Errorf("client still has an uncertain write batch")
	}
	if c.current != nil {
		return fmt.Errorf("client still has request %d in flight", c.current.id)
	}
	if c.haveTimer {
		return fmt.Errorf("client still has a request timer pending")
	}
	if err := c.reads.CheckRead(); err != nil {
		return err
	}
	return nil
}

func (c *storageClient) Snapshot() []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "S3CL id=%d req=%d write=%d keyCursor=%d up=%t timer=%t current=%t uncertain=%t uID=%d sent=%d acked=%d gets=%d probes=%d crashes=%d",
		c.env.ID(), c.reqSeq, c.writeSeq, c.writeKeyCursor, c.storageUp, c.haveTimer, c.current != nil,
		c.uncertain, c.uncertainID, c.sent, c.acked, c.gets, c.probes, c.crashes)
	fmt.Fprintf(&b, " lifetime-flushes=%d lifetime-compactions=%d",
		c.progress.maxFlushes, c.progress.maxCompactions)
	fmt.Fprintf(&b, " oracle=%x", c.oracle.Snapshot())
	if c.current != nil {
		fmt.Fprintf(&b, " cur=|kind=%d id=%d key=%x probe=%t idx=%d found=%t value=%x",
			c.current.kind, c.current.id, []byte(c.current.key), c.current.probe,
			c.current.probeIndex, c.current.expected.Found, c.current.expected.Value)
		batchOpsText(&b, c.current.batch)
	}
	if c.uncertain {
		fmt.Fprintf(&b, " uncertain-batch=|id=%d", c.uncertainID)
		batchOpsText(&b, c.uncertainBt)
	}
	if c.probe != nil {
		fmt.Fprintf(&b, " probe=|id=%d next=%d dist=%d applied=%d base=%d keys=%d",
			c.probe.writeID, c.probe.next, c.probe.distinguishing,
			c.probe.appliedVotes, c.probe.baseVotes, len(c.probe.keys))
	}
	ids := make([]uint64, 0, len(c.resolved))
	for id := range c.resolved {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	fmt.Fprintf(&b, " resolved=%d", len(ids))
	for _, id := range ids {
		fmt.Fprintf(&b, " %d:%t", id, c.resolved[id])
	}
	phases := make([]string, 0, len(c.crashPhases))
	for phase := range c.crashPhases {
		phases = append(phases, phase)
	}
	sort.Strings(phases)
	fmt.Fprintf(&b, " phases=%d", len(phases))
	for _, phase := range phases {
		fmt.Fprintf(&b, " %s:%d", phase, c.crashPhases[phase])
	}
	return []byte(b.String())
}

func batchOpsText(b *strings.Builder, batch storage.Batch) {
	fmt.Fprintf(b, " ai=%d n=%d", batch.AppliedIndex, len(batch.Ops))
	for _, op := range batch.Ops {
		fmt.Fprintf(b, " |%s:%x:%x", op.Kind, op.Key, op.Value)
	}
}

func sameWorldValue(a, b storage.WorldValue) bool {
	return a.Found == b.Found && bytes.Equal(a.Value, b.Value)
}

func storageValue(seq uint64, op int) []byte {
	if (seq+uint64(op))%9 == 0 {
		return []byte{}
	}
	return []byte(fmt.Sprintf("v%04d-%02d", seq%10000, op))
}

func storageKey(i int) string {
	return fmt.Sprintf("key-%03d", i)
}

// storageView returns the storage node's current view even while it is
// recovering; the chaos driver needs the exact in-flight phase.
func storageView(s *sim.Sim) (storage.View, bool) {
	node, up := s.Node(StorageNodeID)
	if !up {
		return storage.View{}, false
	}
	viewer, ok := node.(interface{ View() storage.View })
	if !ok {
		panic("scenarios: storage node does not implement View()")
	}
	return viewer.View(), true
}

func storageClientNode(s *sim.Sim) *storageClient {
	node, up := s.Node(StorageClientID)
	if !up {
		return nil
	}
	client, _ := node.(*storageClient)
	return client
}

// storageCrashPhases exposes the recorded crash phases of the current seed.
func storageCrashPhases(s *sim.Sim) map[string]uint64 {
	client := storageClientNode(s)
	if client == nil {
		return nil
	}
	out := make(map[string]uint64, len(client.crashPhases))
	for phase, count := range client.crashPhases {
		out[phase] = count
	}
	return out
}
