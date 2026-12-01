package storage

import (
	"fmt"

	"raftkv/internal/sim"
)

// OpKind identifies a mutation in a batch or WAL record.
type OpKind uint8

const (
	// OpPut stores a value. An empty value is a live key with a zero-length
	// value, not a tombstone.
	OpPut OpKind = 1
	// OpDelete removes a key by writing a tombstone.
	OpDelete OpKind = 2
)

func (k OpKind) String() string {
	switch k {
	case OpPut:
		return "put"
	case OpDelete:
		return "delete"
	default:
		return fmt.Sprintf("op(%d)", uint8(k))
	}
}

// Op is one mutation. Delete ops must not carry a value.
type Op struct {
	Kind  OpKind
	Key   []byte
	Value []byte
}

// Batch is the atomic unit of the write path. AppliedIndex is optional; when
// nonzero it is written in the same WAL record as the operations, so data and
// the Stage 4 applied index commit atomically.
type Batch struct {
	AppliedIndex uint64
	Ops          []Op
}

// Entry is a versioned in-memory value. A nil Value is a tombstone; a non-nil
// zero-length Value is a live key with an empty value.
type Entry struct {
	Value []byte
	Seq   uint64
}

// Config controls the storage node. Zero fields are replaced by their
// defaults; out-of-range values are rejected when the factory is built.
type Config struct {
	FlushBytes          int
	FlushEntries        int
	WALSegmentBytes     int
	CompactionThreshold int
	MaxBatchOps         int
	MaxKeyBytes         int
	MaxValueBytes       int
	// OnDurable is called exactly once per acknowledged batch, in batch order,
	// after the WAL sync completion and the memtable apply, before the response
	// is sent. It must not call back into the node or perform I/O. The callback
	// is not invoked during restart replay; Stage 4 resumes from
	// View.AppliedIndex instead.
	OnDurable func(Batch)
}

// TableInfo is the manifest metadata for one live SSTable. Stage 3A never
// creates tables; the type is defined here because View is part of the actor
// contract.
type TableInfo struct {
	ID             uint64
	MinSeq         uint64
	MaxSeq         uint64
	EntryCount     uint32
	TombstoneCount uint32
	FileSize       uint64
	ContentHash    uint64
	SmallestKey    []byte
	LargestKey     []byte
}

// WALInfo describes one WAL segment as seen by recovery or the live node.
type WALInfo struct {
	ID          uint64
	Size        uint64
	MaxBatchSeq uint64
	ValidEnd    uint64
	Truncated   bool
	Reason      string
}

// Phase is the single in-flight disk operation of the node.
type Phase uint8

const (
	PhaseIdle Phase = iota
	PhaseRecoverList
	PhaseRecoverManifest
	PhaseRecoverTable
	PhaseRecoverWAL
	PhaseRecoverRewrite
	PhaseRecoverInitialManifestWrite
	PhaseRecoverInitialManifestSync
	PhaseWALAppend
	PhaseWALSync
	PhaseFlushWrite
	PhaseFlushSync
	PhaseFlushManifestWrite
	PhaseFlushManifestSync
	PhaseCompactWrite
	PhaseCompactSync
	PhaseCompactManifestWrite
	PhaseCompactManifestSync
	phaseCount
)

func (p Phase) String() string {
	switch p {
	case PhaseIdle:
		return "idle"
	case PhaseRecoverList:
		return "recover-list"
	case PhaseRecoverManifest:
		return "recover-manifest"
	case PhaseRecoverTable:
		return "recover-table"
	case PhaseRecoverWAL:
		return "recover-wal"
	case PhaseRecoverRewrite:
		return "recover-rewrite"
	case PhaseRecoverInitialManifestWrite:
		return "recover-initial-manifest-write"
	case PhaseRecoverInitialManifestSync:
		return "recover-initial-manifest-sync"
	case PhaseWALAppend:
		return "wal-append"
	case PhaseWALSync:
		return "wal-sync"
	case PhaseFlushWrite:
		return "flush-write"
	case PhaseFlushSync:
		return "flush-sync"
	case PhaseFlushManifestWrite:
		return "flush-manifest-write"
	case PhaseFlushManifestSync:
		return "flush-manifest-sync"
	case PhaseCompactWrite:
		return "compact-write"
	case PhaseCompactSync:
		return "compact-sync"
	case PhaseCompactManifestWrite:
		return "compact-manifest-write"
	case PhaseCompactManifestSync:
		return "compact-manifest-sync"
	default:
		return fmt.Sprintf("phase(%d)", uint8(p))
	}
}

// View is the read-only surface used by the scenario and invariants.
type View struct {
	ID                 sim.NodeID
	Incarnation        uint64
	Recovering         bool
	Phase              Phase
	Busy               bool
	NextBatchSeq       uint64
	LastAppliedSeq     uint64
	LastDurableSeq     uint64
	LastFlushedSeq     uint64
	AppliedIndex       uint64
	ManifestGeneration uint64
	NextSSTID          uint64
	NextWALID          uint64
	ActiveEntries      int
	ActiveBytes        int
	ImmutableEntries   int
	ImmutableBytes     int
	TombstoneCount     int
	Tables             []TableInfo
	WAL                []WALInfo
	KV                 map[string]Entry
	PhaseCounts        []uint64
	Flushes            uint64
	Compactions        uint64
	WALTruncations     uint64
	LastRecoveryNote   string
	UnknownFiles       []string
}

func normalizeConfig(cfg Config) Config {
	if cfg.FlushBytes == 0 {
		cfg.FlushBytes = defaultFlushBytes
	}
	if cfg.FlushEntries == 0 {
		cfg.FlushEntries = defaultFlushEntries
	}
	if cfg.WALSegmentBytes == 0 {
		cfg.WALSegmentBytes = defaultWALSegmentBytes
	}
	if cfg.CompactionThreshold == 0 {
		cfg.CompactionThreshold = defaultCompactionThreshold
	}
	if cfg.MaxBatchOps == 0 {
		cfg.MaxBatchOps = globalMaxBatchOps
	}
	if cfg.MaxKeyBytes == 0 {
		cfg.MaxKeyBytes = globalMaxKeyBytes
	}
	if cfg.MaxValueBytes == 0 {
		cfg.MaxValueBytes = globalMaxValueBytes
	}
	return cfg
}

func validateConfig(cfg Config) error {
	if cfg.FlushBytes <= 0 {
		return fmt.Errorf("storage: FlushBytes must be positive, got %d", cfg.FlushBytes)
	}
	if cfg.FlushEntries <= 0 {
		return fmt.Errorf("storage: FlushEntries must be positive, got %d", cfg.FlushEntries)
	}
	if cfg.WALSegmentBytes <= 0 || cfg.WALSegmentBytes > maxWALSegmentBytes {
		return fmt.Errorf("storage: WALSegmentBytes must be in 1..%d, got %d",
			maxWALSegmentBytes, cfg.WALSegmentBytes)
	}
	if cfg.CompactionThreshold <= 0 {
		return fmt.Errorf("storage: CompactionThreshold must be positive, got %d", cfg.CompactionThreshold)
	}
	if cfg.MaxBatchOps <= 0 || cfg.MaxBatchOps > globalMaxBatchOps {
		return fmt.Errorf("storage: MaxBatchOps must be in 1..%d, got %d",
			globalMaxBatchOps, cfg.MaxBatchOps)
	}
	if cfg.MaxKeyBytes <= 0 || cfg.MaxKeyBytes > globalMaxKeyBytes {
		return fmt.Errorf("storage: MaxKeyBytes must be in 1..%d, got %d",
			globalMaxKeyBytes, cfg.MaxKeyBytes)
	}
	if cfg.MaxValueBytes <= 0 || cfg.MaxValueBytes > globalMaxValueBytes {
		return fmt.Errorf("storage: MaxValueBytes must be in 1..%d, got %d",
			globalMaxValueBytes, cfg.MaxValueBytes)
	}
	return nil
}

func limitsFromConfig(cfg Config) limits {
	return limits{
		maxBatchOps:   cfg.MaxBatchOps,
		maxKeyBytes:   cfg.MaxKeyBytes,
		maxValueBytes: cfg.MaxValueBytes,
	}
}

func cloneValue(v []byte) []byte {
	if v == nil {
		return nil
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out
}

func cloneEntry(e Entry) Entry {
	return Entry{Value: cloneValue(e.Value), Seq: e.Seq}
}

func cloneOp(op Op) Op {
	return Op{Kind: op.Kind, Key: cloneValue(op.Key), Value: cloneValue(op.Value)}
}

func cloneBatch(batch Batch) Batch {
	out := Batch{AppliedIndex: batch.AppliedIndex, Ops: make([]Op, len(batch.Ops))}
	for i, op := range batch.Ops {
		out.Ops[i] = cloneOp(op)
	}
	return out
}

func validateBatch(batch Batch, lim limits) error {
	n := len(batch.Ops)
	if n < 1 || n > lim.maxBatchOps {
		return fmt.Errorf("batch has %d ops, want 1..%d", n, lim.maxBatchOps)
	}
	total := minWALPayload
	for i, op := range batch.Ops {
		if op.Kind != OpPut && op.Kind != OpDelete {
			return fmt.Errorf("op %d has kind %d, want put or delete", i, op.Kind)
		}
		if len(op.Key) < 1 || len(op.Key) > lim.maxKeyBytes {
			return fmt.Errorf("op %d key length %d, want 1..%d", i, len(op.Key), lim.maxKeyBytes)
		}
		switch op.Kind {
		case OpPut:
			if len(op.Value) > lim.maxValueBytes {
				return fmt.Errorf("op %d value length %d exceeds %d", i, len(op.Value), lim.maxValueBytes)
			}
			total += 1 + 4 + len(op.Key) + 4 + len(op.Value)
		case OpDelete:
			if len(op.Value) != 0 {
				return fmt.Errorf("op %d is a delete with a non-empty value", i)
			}
			total += 1 + 4 + len(op.Key)
		}
	}
	if total > maxWALPayload {
		return fmt.Errorf("batch payload is %d bytes, want at most %d", total, maxWALPayload)
	}
	return nil
}
