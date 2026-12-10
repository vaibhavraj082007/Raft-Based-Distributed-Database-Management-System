package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"

	"raftkv/internal/raft"
	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// advanceBoot moves storage recovery, deterministic genesis, and Raft startup
// forward. It reports whether it changed anything.
func (n *Node) advanceBoot() bool {
	if n.genesisDone {
		return false
	}
	view := n.storageNode.View()
	if view.Recovering {
		n.storageReady = false
		return false
	}
	if !n.storageReady {
		n.storageReady = true
		return true
	}
	if n.genesisActive {
		return false
	}

	contents, err := inspectStorage(view.KV)
	if err != nil {
		panic(fmt.Sprintf("kv: node %d recovered corrupt state: %v", n.id, err))
	}
	if contents.hasFormat && contents.hasGenesis {
		wantCount := len(n.cfg.InitialState)
		wantHash := initialStateHash(n.cfg.InitialState)
		if contents.genesisCount != wantCount || contents.genesisHash != wantHash {
			panic(fmt.Sprintf(
				"kv: node %d genesis marker (count=%d hash=%016x) does not match config (count=%d hash=%016x)",
				n.id, contents.genesisCount, contents.genesisHash, wantCount, wantHash))
		}
		if (!contents.hasApplied || contents.applied == 0) && contents.dedupCount == 0 {
			if err := verifyInitialUserState(view.KV, n.cfg.InitialState); err != nil {
				panic(fmt.Sprintf("kv: node %d recovered unapplied state: %v", n.id, err))
			}
		}
		n.loadState(view.KV)
		n.genesisDone = true
		n.startRaft()
		return true
	}

	if contents.hasFormat {
		if (contents.hasApplied && contents.applied != 0) || contents.dedupCount > 0 {
			panic(fmt.Sprintf("kv: node %d has a format marker but no complete genesis marker", n.id))
		}
		// A crash during genesis leaves the format marker and zero or more
		// user keys. Re-run genesis from the beginning; all writes are
		// idempotent and the final marker makes the snapshot complete.
		n.beginGenesis()
		return true
	}

	if contents.hasGenesis || contents.hasApplied || contents.dedupCount > 0 || contents.hasUserKeys {
		panic(fmt.Sprintf("kv: node %d has state without a format marker", n.id))
	}
	n.beginGenesis()
	return true
}

func (n *Node) beginGenesis() {
	keys := make([]string, 0, len(n.cfg.InitialState))
	for key := range n.cfg.InitialState {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	const chunkSize = 50
	chunks := (len(keys) + chunkSize - 1) / chunkSize
	if chunks == 0 {
		chunks = 1
	}
	queue := make([][]storage.Op, 0, chunks)
	marker := encodeGenesisMarker(len(keys), initialStateHash(n.cfg.InitialState))
	format := []byte{0, KVFormatVersion}
	for chunk := 0; chunk < chunks; chunk++ {
		var ops []storage.Op
		if chunk == 0 {
			ops = append(ops, storage.Op{Kind: storage.OpPut, Key: cloneBytes(formatKey), Value: format})
		}
		start := chunk * chunkSize
		end := start + chunkSize
		if end > len(keys) {
			end = len(keys)
		}
		for _, key := range keys[start:end] {
			ops = append(ops, storage.Op{
				Kind:  storage.OpPut,
				Key:   []byte(key),
				Value: cloneBytes(n.cfg.InitialState[key]),
			})
		}
		if chunk == chunks-1 {
			ops = append(ops, storage.Op{Kind: storage.OpPut, Key: cloneBytes(genesisKey), Value: marker})
		}
		queue = append(queue, ops)
	}
	n.genesisQueue = queue
	n.genesisNext = 0
	n.genesisCompleted = 0
	n.genesisActive = true
	n.submitGenesisChunk()
}

func (n *Node) submitGenesisChunk() {
	if n.genesisNext >= len(n.genesisQueue) {
		return
	}
	ops := n.genesisQueue[n.genesisNext]
	n.genesisNext++
	n.nextBootRequest++
	req := storage.Request{
		Kind:      storage.RequestWrite,
		RequestID: n.nextBootRequest,
		Ops:       ops,
	}
	payload, err := storage.EncodeRequest(req)
	if err != nil {
		panic(fmt.Sprintf("kv: node %d encoding genesis chunk: %v", n.id, err))
	}
	n.storageNode.HandleMessage(sim.Message{
		From: n.id, To: n.id, Kind: storage.KindRequest, Payload: payload,
	})
}

func (n *Node) onGenesisDurable() {
	if !n.genesisActive {
		panic(fmt.Sprintf("kv: node %d genesis batch durable outside genesis", n.id))
	}
	n.genesisCompleted++
	if n.genesisCompleted < len(n.genesisQueue) {
		n.submitGenesisChunk()
		return
	}
	n.loadState(n.storageNode.View().KV)
	n.genesisActive = false
	n.genesisDone = true
	n.durableIndex = 0
	n.startRaft()
}

func (n *Node) startRaft() {
	if n.raftStarted {
		panic(fmt.Sprintf("kv: node %d started Raft twice", n.id))
	}
	n.bootDurableIndex = n.durableIndex
	n.raftStarted = true
	n.raftNode.Start()
	pending := n.preRaftInbox
	n.preRaftInbox = nil
	for _, msg := range pending {
		n.raftNode.HandleMessage(msg)
	}
}

func (n *Node) loadState(kv map[string]storage.Entry) {
	user := make(map[string][]byte)
	dedup := make(map[ClientSeq]DedupRecord)
	var applied uint64
	for key, entry := range kv {
		if len(key) == 0 {
			panic(fmt.Sprintf("kv: node %d recovered an empty key", n.id))
		}
		if key[0] != 0 {
			if len(key) > MaxKeyBytes {
				panic(fmt.Sprintf("kv: node %d recovered oversized user key", n.id))
			}
			user[key] = cloneBytes(entry.Value)
			continue
		}
		switch {
		case bytes.Equal([]byte(key), formatKey):
			if len(entry.Value) != 2 || binary.BigEndian.Uint16(entry.Value) != KVFormatVersion {
				panic(fmt.Sprintf("kv: node %d recovered a bad format marker", n.id))
			}
		case bytes.Equal([]byte(key), genesisKey):
			if _, _, err := decodeGenesisMarker(entry.Value); err != nil {
				panic(fmt.Sprintf("kv: node %d recovered a bad genesis marker: %v", n.id, err))
			}
		case bytes.Equal([]byte(key), appliedKey):
			if len(entry.Value) != 8 {
				panic(fmt.Sprintf("kv: node %d recovered applied marker of %d bytes", n.id, len(entry.Value)))
			}
			applied = binary.BigEndian.Uint64(entry.Value)
		case bytes.HasPrefix([]byte(key), dedupPrefix):
			cs, ok := parseDedupKey([]byte(key))
			if !ok {
				panic(fmt.Sprintf("kv: node %d recovered malformed dedup key %q", n.id, key))
			}
			rec, err := decodeDedupRecord(entry.Value)
			if err != nil {
				panic(fmt.Sprintf("kv: node %d recovered bad dedup record for %d/%d: %v", n.id, cs.ClientID, cs.Seq, err))
			}
			dedup[cs] = rec
		default:
			panic(fmt.Sprintf("kv: node %d recovered unknown internal key %q", n.id, key))
		}
	}
	n.userKV = user
	n.dedup = dedup
	n.durableIndex = applied
	n.submittedIndex = applied
	n.logicalDirty = true
}

type storageContents struct {
	hasFormat    bool
	format       uint16
	hasGenesis   bool
	genesisCount int
	genesisHash  uint64
	hasApplied   bool
	applied      uint64
	dedupCount   int
	hasUserKeys  bool
}

func inspectStorage(kv map[string]storage.Entry) (storageContents, error) {
	var out storageContents
	for key, entry := range kv {
		if len(key) == 0 {
			return out, fmt.Errorf("empty key")
		}
		if key[0] != 0 {
			out.hasUserKeys = true
			continue
		}
		switch {
		case bytes.Equal([]byte(key), formatKey):
			if out.hasFormat {
				return out, fmt.Errorf("duplicate format marker")
			}
			if len(entry.Value) != 2 {
				return out, fmt.Errorf("format marker is %d bytes", len(entry.Value))
			}
			out.hasFormat = true
			out.format = binary.BigEndian.Uint16(entry.Value)
			if out.format != KVFormatVersion {
				return out, fmt.Errorf("format version %d, want %d", out.format, KVFormatVersion)
			}
		case bytes.Equal([]byte(key), genesisKey):
			if out.hasGenesis {
				return out, fmt.Errorf("duplicate genesis marker")
			}
			count, hash, err := decodeGenesisMarker(entry.Value)
			if err != nil {
				return out, err
			}
			out.hasGenesis = true
			out.genesisCount = count
			out.genesisHash = hash
		case bytes.Equal([]byte(key), appliedKey):
			if len(entry.Value) != 8 {
				return out, fmt.Errorf("applied marker is %d bytes", len(entry.Value))
			}
			out.hasApplied = true
			out.applied = binary.BigEndian.Uint64(entry.Value)
		case bytes.HasPrefix([]byte(key), dedupPrefix):
			cs, ok := parseDedupKey([]byte(key))
			if !ok {
				return out, fmt.Errorf("malformed dedup key %q", key)
			}
			if _, err := decodeDedupRecord(entry.Value); err != nil {
				return out, fmt.Errorf("bad dedup record for %d/%d: %w", cs.ClientID, cs.Seq, err)
			}
			out.dedupCount++
		default:
			return out, fmt.Errorf("unknown internal key %q", key)
		}
	}
	return out, nil
}

func verifyInitialUserState(kv map[string]storage.Entry, initial map[string][]byte) error {
	seen := 0
	for key, entry := range kv {
		if len(key) == 0 || key[0] == 0 {
			continue
		}
		want, ok := initial[key]
		if !ok {
			return fmt.Errorf("user key %q is not in the initial state", key)
		}
		if !bytes.Equal(entry.Value, want) {
			return fmt.Errorf("user key %q does not match the initial state", key)
		}
		seen++
	}
	if seen != len(initial) {
		return fmt.Errorf("recovered %d user keys, initial state has %d", seen, len(initial))
	}
	return nil
}

// applyEntry applies one committed Raft entry to the in-memory logical state
// and returns the storage ops plus the response to send when a client is
// waiting for this index.
func (n *Node) applyEntry(entry raft.Entry) ([]storage.Op, Response, bool) {
	applied := storage.Op{Kind: storage.OpPut, Key: cloneBytes(appliedKey), Value: appliedValue(entry.Index)}
	if entry.Kind == raft.EntryNoop {
		if _, _, ok := n.raftNode.PendingClient(entry.Index); ok {
			panic(fmt.Sprintf("kv: node %d pending client for no-op entry %d", n.id, entry.Index))
		}
		return []storage.Op{applied}, Response{}, false
	}
	if entry.Kind != raft.EntryCommand {
		panic(fmt.Sprintf("kv: node %d applying entry kind %d", n.id, entry.Kind))
	}

	envelope := raft.DecodeClientRequest(entry.Data)
	if envelope.ClientID == 0 || envelope.Seq == 0 {
		panic(fmt.Sprintf("kv: node %d entry %d has zero client identity", n.id, entry.Index))
	}
	req, err := DecodeRequest(envelope.Data)
	if err != nil {
		panic(fmt.Sprintf("kv: node %d entry %d has an invalid command: %v", n.id, entry.Index, err))
	}
	if req.ClientID != envelope.ClientID || req.Seq != envelope.Seq {
		panic(fmt.Sprintf("kv: node %d entry %d envelope identity %d/%d, command %d/%d",
			n.id, entry.Index, envelope.ClientID, envelope.Seq, req.ClientID, req.Seq))
	}
	if isReplicaID(n.cfg, req.ClientID) {
		panic(fmt.Sprintf("kv: node %d client ID %d collides with a replica ID", n.id, req.ClientID))
	}

	cs := ClientSeq{ClientID: envelope.ClientID, Seq: envelope.Seq}
	fp := commandFingerprint(envelope.Data)
	ops := make([]storage.Op, 0, len(req.Ops)+2)
	var resp Response
	duplicate := false
	if cached, ok := n.dedup[cs]; ok {
		if cached.Fingerprint != fp {
			panic(fmt.Sprintf("kv: node %d dedup fingerprint conflict for client %d seq %d",
				n.id, cs.ClientID, cs.Seq))
		}
		duplicate = true
		resp = Response{
			Kind:     req.Kind,
			Status:   cached.Status,
			ClientID: req.ClientID,
			Seq:      req.Seq,
			Found:    cached.Found,
			Value:    cloneBytes(cached.Value),
		}
	} else {
		var userOps []storage.Op
		resp, userOps = n.applyRequest(req)
		rec := DedupRecord{
			Version:     dedupRecordVersion,
			Status:      resp.Status,
			Found:       resp.Found,
			Fingerprint: fp,
			Value:       cloneBytes(resp.Value),
		}
		ops = append(ops, userOps...)
		ops = append(ops, storage.Op{
			Kind:  storage.OpPut,
			Key:   dedupKey(cs.ClientID, cs.Seq),
			Value: encodeDedupRecord(rec),
		})
		n.dedup[cs] = rec
		n.logicalDirty = true
	}
	ops = append(ops, applied)

	clientID, seq, pending := n.raftNode.PendingClient(entry.Index)
	if pending {
		if clientID != req.ClientID || seq != req.Seq {
			panic(fmt.Sprintf("kv: node %d entry %d pending client %d/%d, command %d/%d",
				n.id, entry.Index, clientID, seq, req.ClientID, req.Seq))
		}
		resp.ClientID = req.ClientID
		resp.Seq = req.Seq
		resp.Kind = req.Kind
		n.pendingResponses[entry.Index] = resp
	}
	if n.cfg.TrackApplied {
		n.appliedLog = append(n.appliedLog, AppliedCommand{
			Index:     entry.Index,
			Term:      entry.Term,
			Duplicate: duplicate,
			Request:   cloneRequest(req),
			Response:  cloneResponse(resp),
		})
	}
	return ops, resp, pending
}

func (n *Node) applyRequest(req Request) (Response, []storage.Op) {
	resp := Response{Kind: req.Kind, Status: StatusOK, ClientID: req.ClientID, Seq: req.Seq}
	switch req.Kind {
	case RequestGet:
		value, found := n.userKV[string(req.Key)]
		resp.Found = found
		if found {
			resp.Value = cloneBytes(value)
		}
		return resp, nil
	case RequestBatch:
		for _, cond := range req.Conditions {
			value, found := n.userKV[string(cond.Key)]
			if found != cond.Found {
				resp.Status = StatusAborted
				return resp, nil
			}
			if cond.Found && !bytes.Equal(value, cond.Value) {
				resp.Status = StatusAborted
				return resp, nil
			}
		}
		ops := make([]storage.Op, 0, len(req.Ops))
		for _, op := range req.Ops {
			switch op.Kind {
			case OpPut:
				n.userKV[string(op.Key)] = cloneBytes(op.Value)
				ops = append(ops, storage.Op{
					Kind:  storage.OpPut,
					Key:   cloneBytes(op.Key),
					Value: cloneBytes(op.Value),
				})
			case OpDelete:
				delete(n.userKV, string(op.Key))
				ops = append(ops, storage.Op{
					Kind: storage.OpDelete,
					Key:  cloneBytes(op.Key),
				})
			default:
				panic(fmt.Sprintf("kv: node %d applying unknown op kind %d", n.id, op.Kind))
			}
		}
		return resp, ops
	default:
		panic(fmt.Sprintf("kv: node %d applying unknown request kind %d", n.id, req.Kind))
	}
}

func hasAppliedOp(batch storage.Batch, index uint64) bool {
	for _, op := range batch.Ops {
		if op.Kind != storage.OpPut || !bytes.Equal(op.Key, appliedKey) {
			continue
		}
		if len(op.Value) != 8 || binary.BigEndian.Uint64(op.Value) != index {
			return false
		}
		return true
	}
	return false
}
