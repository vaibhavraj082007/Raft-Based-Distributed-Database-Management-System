package kv

import (
	"encoding/binary"
	"fmt"
	"sort"

	"raftkv/internal/raft"
	"raftkv/internal/sim"
	"raftkv/internal/storage"
)

// Wire and state constants.
const (
	KVFormatVersion = 1

	MaxCommandBytes      = 4000
	MaxKeyBytes          = 256
	MaxValueBytes        = 3500
	MaxBatchOps          = 60
	MaxConditions        = 60
	MaxErrorBytes        = 512
	MaxInitialStateKeys  = 1024
	MaxInitialStateBytes = 1 << 20
	MaxClientID          = 65535

	maxResponseBytes   = 8192
	dedupRecordVersion = 1
)

// RequestKind identifies a client request.
type RequestKind uint8

const (
	RequestGet   RequestKind = 1
	RequestBatch RequestKind = 2
)

// Condition is an equality test evaluated against the pre-batch state. When
// Found is false, Value must be empty and the key must be absent.
type Condition struct {
	Key   []byte
	Found bool
	Value []byte
}

// OpKind identifies a mutation in a Batch request.
type OpKind uint8

const (
	OpPut    OpKind = 1
	OpDelete OpKind = 2
)

// Op is one mutation. Delete ops carry no value.
type Op struct {
	Kind  OpKind
	Key   []byte
	Value []byte
}

// Request is one logical client operation.
type Request struct {
	Kind       RequestKind
	ClientID   sim.NodeID
	Seq        uint64
	Key        []byte
	Conditions []Condition
	Ops        []Op
}

// Status is the outcome of a logical operation.
type Status uint8

const (
	StatusOK        Status = 1
	StatusAborted   Status = 2
	StatusNotLeader Status = 3
	StatusRetry     Status = 4
	StatusError     Status = 5
)

func (s Status) String() string {
	switch s {
	case StatusOK:
		return "ok"
	case StatusAborted:
		return "aborted"
	case StatusNotLeader:
		return "not-leader"
	case StatusRetry:
		return "retry"
	case StatusError:
		return "error"
	default:
		return fmt.Sprintf("status(%d)", uint8(s))
	}
}

// Response is the deterministic reply to a completed logical operation.
type Response struct {
	Kind         RequestKind
	Status       Status
	ClientID     sim.NodeID
	Seq          uint64
	Term         uint64
	LeaderID     sim.NodeID
	AppliedIndex uint64
	Found        bool
	Value        []byte
	Err          string
}

// AppliedCommand is an optional per-node apply record used by invariants.
type AppliedCommand struct {
	Index     uint64
	Term      uint64
	Duplicate bool
	Request   Request
	Response  Response
}

// ClientSeq is the deduplication key for one logical operation.
type ClientSeq struct {
	ClientID sim.NodeID
	Seq      uint64
}

// DedupRecord is the durable result of the first application of a command.
type DedupRecord struct {
	Version     uint8
	Status      Status
	Found       bool
	Fingerprint uint64
	Value       []byte
}

// Config controls one KV replica. Peers excludes ID and must be sorted.
type Config struct {
	ID    sim.NodeID
	Peers []sim.NodeID

	HeartbeatInterval  sim.Tick
	ElectionTimeoutMin sim.Tick
	ElectionTimeoutMax sim.Tick
	MaxAppendEntries   int

	StorageFlushEntries        int
	StorageFlushBytes          int
	StorageWALSegmentBytes     int
	StorageCompactionThreshold int

	InitialState map[string][]byte

	ObserveApply    func(raft.Entry)
	ObserveResponse func(Response, storage.View)
	TrackApplied    bool
}

// Internal key layout. Every reserved key begins with 0x00, which user keys may
// not use.
var (
	formatKey   = []byte("\x00kv/format")
	genesisKey  = []byte("\x00kv/genesis")
	appliedKey  = []byte("\x00kv/applied")
	dedupPrefix = []byte("\x00kv/dedup/")
)

const (
	genesisMarkerSize = 14 // u16 version + u32 key count + u64 state hash
	dedupKeySize      = 20 // 10-byte prefix + u16 client + u64 seq
	dedupHeaderSize   = 16
)

func normalizeConfig(cfg Config) Config {
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 3
	}
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 12
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = 24
	}
	if cfg.MaxAppendEntries == 0 {
		cfg.MaxAppendEntries = 64
	}
	return cfg
}

func validateConfig(cfg Config) {
	if cfg.ID == 0 {
		panic("kv: node ID must be non-zero")
	}
	if cfg.HeartbeatInterval < 1 {
		panic("kv: HeartbeatInterval must be >= 1")
	}
	if cfg.ElectionTimeoutMin < 3*cfg.HeartbeatInterval {
		panic("kv: ElectionTimeoutMin must be at least 3*HeartbeatInterval")
	}
	if cfg.ElectionTimeoutMax < cfg.ElectionTimeoutMin {
		panic("kv: ElectionTimeoutMax must be >= ElectionTimeoutMin")
	}
	if cfg.MaxAppendEntries < 1 {
		panic("kv: MaxAppendEntries must be >= 1")
	}
	var prev sim.NodeID
	for _, peer := range cfg.Peers {
		if peer == 0 {
			panic("kv: peer ID must be non-zero")
		}
		if peer == cfg.ID {
			panic("kv: peer list must not contain the node itself")
		}
		if prev != 0 && peer <= prev {
			panic("kv: peers must be sorted ascending and unique")
		}
		prev = peer
	}
	if len(cfg.InitialState) > MaxInitialStateKeys {
		panic(fmt.Sprintf("kv: initial state has %d keys, cap %d", len(cfg.InitialState), MaxInitialStateKeys))
	}
	var total int
	for _, key := range sortedUserKeys(cfg.InitialState) {
		value := cfg.InitialState[key]
		if len(key) < 1 || len(key) > MaxKeyBytes {
			panic(fmt.Sprintf("kv: initial state key length %d, want 1..%d", len(key), MaxKeyBytes))
		}
		if key[0] == 0 {
			panic(fmt.Sprintf("kv: initial state key %q uses the reserved 0x00 prefix", key))
		}
		if len(value) > MaxValueBytes {
			panic(fmt.Sprintf("kv: initial state value for %q is %d bytes, cap %d", key, len(value), MaxValueBytes))
		}
		total += len(key) + len(value)
	}
	if total > MaxInitialStateBytes {
		panic(fmt.Sprintf("kv: initial state is %d bytes, cap %d", total, MaxInitialStateBytes))
	}
}

func isReplicaID(cfg Config, id sim.NodeID) bool {
	if id == cfg.ID {
		return true
	}
	for _, peer := range cfg.Peers {
		if id == peer {
			return true
		}
	}
	return false
}

func isUserKey(key []byte) bool {
	return len(key) > 0 && key[0] != 0
}

// ValidateRequest checks every limit that applies to an encoded request.
func ValidateRequest(req Request) error {
	if req.ClientID == 0 || req.ClientID > MaxClientID {
		return fmt.Errorf("client ID %d, want 1..%d", req.ClientID, MaxClientID)
	}
	if req.Seq == 0 {
		return fmt.Errorf("sequence must be non-zero")
	}
	switch req.Kind {
	case RequestGet:
		if len(req.Key) < 1 || len(req.Key) > MaxKeyBytes {
			return fmt.Errorf("get key length %d, want 1..%d", len(req.Key), MaxKeyBytes)
		}
		if !isUserKey(req.Key) {
			return fmt.Errorf("get key uses the reserved 0x00 prefix")
		}
		if len(req.Conditions) != 0 || len(req.Ops) != 0 {
			return fmt.Errorf("get must not carry conditions or ops")
		}
	case RequestBatch:
		if len(req.Key) != 0 {
			return fmt.Errorf("batch must not carry a top-level key")
		}
		if len(req.Ops) < 1 || len(req.Ops) > MaxBatchOps {
			return fmt.Errorf("batch has %d ops, want 1..%d", len(req.Ops), MaxBatchOps)
		}
		if len(req.Conditions) > MaxConditions {
			return fmt.Errorf("batch has %d conditions, cap %d", len(req.Conditions), MaxConditions)
		}
		seen := make(map[string]bool, len(req.Conditions))
		for i, cond := range req.Conditions {
			if len(cond.Key) < 1 || len(cond.Key) > MaxKeyBytes {
				return fmt.Errorf("condition %d key length %d, want 1..%d", i, len(cond.Key), MaxKeyBytes)
			}
			if !isUserKey(cond.Key) {
				return fmt.Errorf("condition %d key uses the reserved 0x00 prefix", i)
			}
			if seen[string(cond.Key)] {
				return fmt.Errorf("condition %d repeats key %q", i, cond.Key)
			}
			seen[string(cond.Key)] = true
			if !cond.Found && len(cond.Value) != 0 {
				return fmt.Errorf("condition %d is absent but carries a value", i)
			}
			if len(cond.Value) > MaxValueBytes {
				return fmt.Errorf("condition %d value length %d exceeds %d", i, len(cond.Value), MaxValueBytes)
			}
		}
		for i, op := range req.Ops {
			if len(op.Key) < 1 || len(op.Key) > MaxKeyBytes {
				return fmt.Errorf("op %d key length %d, want 1..%d", i, len(op.Key), MaxKeyBytes)
			}
			if !isUserKey(op.Key) {
				return fmt.Errorf("op %d key uses the reserved 0x00 prefix", i)
			}
			switch op.Kind {
			case OpPut:
				if len(op.Value) > MaxValueBytes {
					return fmt.Errorf("op %d value length %d exceeds %d", i, len(op.Value), MaxValueBytes)
				}
			case OpDelete:
				if len(op.Value) != 0 {
					return fmt.Errorf("op %d is a delete with a non-empty value", i)
				}
			default:
				return fmt.Errorf("op %d has kind %d", i, op.Kind)
			}
		}
	default:
		return fmt.Errorf("request kind %d is unknown", req.Kind)
	}
	return nil
}

func cloneRequest(req Request) Request {
	out := Request{Kind: req.Kind, ClientID: req.ClientID, Seq: req.Seq, Key: cloneBytes(req.Key)}
	if len(req.Conditions) > 0 {
		out.Conditions = make([]Condition, len(req.Conditions))
		for i, cond := range req.Conditions {
			out.Conditions[i] = Condition{Key: cloneBytes(cond.Key), Found: cond.Found, Value: cloneBytes(cond.Value)}
		}
	}
	if len(req.Ops) > 0 {
		out.Ops = make([]Op, len(req.Ops))
		for i, op := range req.Ops {
			out.Ops[i] = Op{Kind: op.Kind, Key: cloneBytes(op.Key), Value: cloneBytes(op.Value)}
		}
	}
	return out
}

func cloneResponse(resp Response) Response {
	out := resp
	out.Value = cloneBytes(resp.Value)
	return out
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func sortedUserKeys(m map[string][]byte) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func dedupKey(client sim.NodeID, seq uint64) []byte {
	key := make([]byte, dedupKeySize)
	copy(key, dedupPrefix)
	binary.BigEndian.PutUint16(key[10:12], uint16(client))
	binary.BigEndian.PutUint64(key[12:20], seq)
	return key
}

func parseDedupKey(key []byte) (ClientSeq, bool) {
	if len(key) != dedupKeySize || string(key[:len(dedupPrefix)]) != string(dedupPrefix) {
		return ClientSeq{}, false
	}
	return ClientSeq{
		ClientID: sim.NodeID(binary.BigEndian.Uint16(key[10:12])),
		Seq:      binary.BigEndian.Uint64(key[12:20]),
	}, true
}

func encodeDedupRecord(rec DedupRecord) []byte {
	b := make([]byte, dedupHeaderSize+len(rec.Value))
	b[0] = rec.Version
	b[1] = byte(rec.Status)
	if rec.Found {
		b[2] = 1
	}
	binary.BigEndian.PutUint64(b[4:12], rec.Fingerprint)
	binary.BigEndian.PutUint32(b[12:16], uint32(len(rec.Value)))
	copy(b[16:], rec.Value)
	return b
}

func decodeDedupRecord(value []byte) (DedupRecord, error) {
	if len(value) < dedupHeaderSize {
		return DedupRecord{}, fmt.Errorf("dedup record is %d bytes, want at least %d", len(value), dedupHeaderSize)
	}
	if value[0] != dedupRecordVersion {
		return DedupRecord{}, fmt.Errorf("dedup record version %d, want %d", value[0], dedupRecordVersion)
	}
	status := Status(value[1])
	if status != StatusOK && status != StatusAborted {
		return DedupRecord{}, fmt.Errorf("dedup record status %d", value[1])
	}
	if value[3] != 0 {
		return DedupRecord{}, fmt.Errorf("dedup record reserved byte is %d", value[3])
	}
	if value[2] > 1 {
		return DedupRecord{}, fmt.Errorf("dedup record flags %d", value[2])
	}
	n := binary.BigEndian.Uint32(value[12:16])
	if int(n) != len(value)-dedupHeaderSize {
		return DedupRecord{}, fmt.Errorf("dedup record value length %d, body %d", n, len(value)-dedupHeaderSize)
	}
	return DedupRecord{
		Version:     value[0],
		Status:      status,
		Found:       value[2] == 1,
		Fingerprint: binary.BigEndian.Uint64(value[4:12]),
		Value:       cloneBytes(value[dedupHeaderSize:]),
	}, nil
}

func appliedValue(index uint64) []byte {
	value := make([]byte, 8)
	binary.BigEndian.PutUint64(value, index)
	return value
}

func encodeGenesisMarker(count int, hash uint64) []byte {
	b := make([]byte, genesisMarkerSize)
	binary.BigEndian.PutUint16(b[0:2], KVFormatVersion)
	binary.BigEndian.PutUint32(b[2:6], uint32(count))
	binary.BigEndian.PutUint64(b[6:14], hash)
	return b
}

func decodeGenesisMarker(value []byte) (count int, hash uint64, err error) {
	if len(value) != genesisMarkerSize {
		return 0, 0, fmt.Errorf("genesis marker is %d bytes, want %d", len(value), genesisMarkerSize)
	}
	version := binary.BigEndian.Uint16(value[0:2])
	if version != KVFormatVersion {
		return 0, 0, fmt.Errorf("genesis marker version %d, want %d", version, KVFormatVersion)
	}
	return int(binary.BigEndian.Uint32(value[2:6])), binary.BigEndian.Uint64(value[6:14]), nil
}

func initialStateHash(state map[string][]byte) uint64 {
	keys := make([]string, 0, len(state))
	for key := range state {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	h := newFingerprint()
	for _, key := range keys {
		h.writeBytes([]byte(key))
		h.writeBytes(state[key])
	}
	return h.sum64()
}

// fingerprint is the FNV-1a 64 hash used for command fingerprints and logical
// state hashes.
type fingerprint struct {
	h   uint64
	set bool
}

func newFingerprint() *fingerprint {
	return &fingerprint{h: 14695981039346656037, set: true}
}

func (f *fingerprint) writeByte(b byte) {
	f.h ^= uint64(b)
	f.h *= 1099511628211
}

func (f *fingerprint) writeU64(v uint64) {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	f.writeRaw(b[:])
}

func (f *fingerprint) writeBytes(b []byte) {
	f.writeU64(uint64(len(b)))
	f.writeRaw(b)
}

func (f *fingerprint) writeRaw(b []byte) {
	for _, x := range b {
		f.writeByte(x)
	}
}

func (f *fingerprint) sum64() uint64 {
	if !f.set {
		panic("kv: fingerprint was not initialized")
	}
	return f.h
}

func commandFingerprint(payload []byte) uint64 {
	h := newFingerprint()
	h.writeBytes(payload)
	return h.sum64()
}
