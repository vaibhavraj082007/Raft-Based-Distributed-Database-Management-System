package storage

import (
	"bytes"
	"fmt"
	"strings"

	"raftkv/internal/sim"
)

// ViewSource resolves a live storage node to a View. It is injectable so the
// Stage 3C invariants can be tested against deliberately broken views without
// constructing a broken production node.
type ViewSource func(s *sim.Sim, id sim.NodeID) (View, bool)

// liveStorageView reads the production node. A down node is reported as
// unavailable; a recovering node is returned so each invariant can decide
// whether to skip it.
func liveStorageView(s *sim.Sim, id sim.NodeID) (View, bool) {
	node, up := s.Node(id)
	if !up {
		return View{}, false
	}
	viewer, ok := node.(interface{ View() View })
	if !ok {
		panic(fmt.Sprintf("storage: node %d does not implement View()", id))
	}
	return viewer.View(), true
}

// OracleInvariant checks the reference oracle after every simulator event.
type OracleInvariant struct {
	id     sim.NodeID
	oracle *Oracle
	source ViewSource
}

// NewOracleInvariant returns the durability/atomicity invariant for one node.
func NewOracleInvariant(id sim.NodeID, oracle *Oracle) *OracleInvariant {
	return NewOracleInvariantWithSource(id, oracle, liveStorageView)
}

// NewOracleInvariantWithSource returns the invariant backed by a custom view
// source. The source must be deterministic and must not mutate state.
func NewOracleInvariantWithSource(id sim.NodeID, oracle *Oracle, source ViewSource) *OracleInvariant {
	if oracle == nil {
		panic("storage: nil oracle")
	}
	if source == nil {
		panic("storage: nil oracle view source")
	}
	return &OracleInvariant{id: id, oracle: oracle, source: source}
}

func (o *OracleInvariant) Name() string { return "storage.oracle" }

func (o *OracleInvariant) Check(s *sim.Sim) error {
	v, ok := o.source(s, o.id)
	if !ok || v.Recovering {
		return nil
	}
	return o.oracle.Check(v)
}

// TombstoneInvariant checks the focused tombstone-safety property: a deleted
// key is never live in the engine's logical map.
type TombstoneInvariant struct {
	id     sim.NodeID
	oracle *Oracle
	source ViewSource
}

// NewTombstoneInvariant returns the no-resurrection invariant.
func NewTombstoneInvariant(id sim.NodeID, oracle *Oracle) *TombstoneInvariant {
	return NewTombstoneInvariantWithSource(id, oracle, liveStorageView)
}

// NewTombstoneInvariantWithSource returns the invariant backed by a custom
// view source.
func NewTombstoneInvariantWithSource(id sim.NodeID, oracle *Oracle, source ViewSource) *TombstoneInvariant {
	if oracle == nil {
		panic("storage: nil oracle")
	}
	if source == nil {
		panic("storage: nil tombstone view source")
	}
	return &TombstoneInvariant{id: id, oracle: oracle, source: source}
}

func (t *TombstoneInvariant) Name() string { return "storage.tombstones" }

func (t *TombstoneInvariant) Check(s *sim.Sim) error {
	v, ok := t.source(s, t.id)
	if !ok || v.Recovering {
		return nil
	}
	for _, key := range t.oracle.DeletedKeys() {
		// An in-flight batch may legally re-put a deleted key before its
		// acknowledgement arrives. The oracle's possible-world check covers
		// that key; unrelated tombstones are still checked per step.
		if !t.oracle.Exact() && t.oracle.PossibleValue(key, true).Found {
			continue
		}
		if _, live := v.KV[key]; live {
			return fmt.Errorf("tombstone: deleted key %q is live in node %d's view", key, t.id)
		}
	}
	return nil
}

// MetadataInvariant enforces manifest, sequence, and applied-index
// monotonicity across every incarnation of one storage node. The tracked
// high-water marks survive crashes; the invariant is only evaluated on a live,
// recovered view.
type MetadataInvariant struct {
	id     sim.NodeID
	source ViewSource
	seen   bool

	lastIncarnation uint64
	lastGeneration  uint64
	lastFlushed     uint64
	lastApplied     uint64
	lastDurable     uint64
	lastIndex       uint64
}

// NewMetadataInvariant returns the metadata-monotonicity invariant.
func NewMetadataInvariant(id sim.NodeID) *MetadataInvariant {
	return NewMetadataInvariantWithSource(id, liveStorageView)
}

// NewMetadataInvariantWithSource returns the invariant backed by a custom view
// source.
func NewMetadataInvariantWithSource(id sim.NodeID, source ViewSource) *MetadataInvariant {
	if source == nil {
		panic("storage: nil metadata view source")
	}
	return &MetadataInvariant{id: id, source: source}
}

func (m *MetadataInvariant) Name() string { return "storage.metadata" }

func (m *MetadataInvariant) Check(s *sim.Sim) error {
	v, ok := m.source(s, m.id)
	if !ok || v.Recovering {
		return nil
	}
	if v.ID != 0 && v.ID != m.id {
		return fmt.Errorf("metadata: view id %d does not match expected node %d", v.ID, m.id)
	}
	if m.seen {
		where := "within incarnation"
		if v.Incarnation != m.lastIncarnation {
			where = fmt.Sprintf("across restart (incarnation %d -> %d)", m.lastIncarnation, v.Incarnation)
		}
		if v.ManifestGeneration < m.lastGeneration {
			return fmt.Errorf("metadata: manifest generation went backwards %s: %d -> %d",
				where, m.lastGeneration, v.ManifestGeneration)
		}
		if v.LastFlushedSeq < m.lastFlushed {
			return fmt.Errorf("metadata: lastFlushedSeq went backwards %s: %d -> %d",
				where, m.lastFlushed, v.LastFlushedSeq)
		}
		if v.LastAppliedSeq < m.lastApplied {
			return fmt.Errorf("metadata: last applied sequence went backwards %s: %d -> %d",
				where, m.lastApplied, v.LastAppliedSeq)
		}
		if v.LastDurableSeq < m.lastDurable {
			return fmt.Errorf("metadata: last durable sequence went backwards %s: %d -> %d",
				where, m.lastDurable, v.LastDurableSeq)
		}
		if v.AppliedIndex < m.lastIndex {
			return fmt.Errorf("metadata: applied index went backwards %s: %d -> %d",
				where, m.lastIndex, v.AppliedIndex)
		}
	}
	if v.LastAppliedSeq < v.LastFlushedSeq {
		return fmt.Errorf("metadata: last applied sequence %d is below lastFlushedSeq %d",
			v.LastAppliedSeq, v.LastFlushedSeq)
	}
	if v.LastDurableSeq < v.LastAppliedSeq {
		return fmt.Errorf("metadata: last durable sequence %d is below last applied sequence %d",
			v.LastDurableSeq, v.LastAppliedSeq)
	}
	if v.NextBatchSeq <= v.LastAppliedSeq {
		return fmt.Errorf("metadata: next batch sequence %d is not above last applied sequence %d",
			v.NextBatchSeq, v.LastAppliedSeq)
	}
	if note := strings.ToLower(v.LastRecoveryNote); note != "" {
		for _, bad := range []string{"corrupt", "failed", "failure", "error", "panic", "invalid"} {
			if strings.Contains(note, bad) {
				return fmt.Errorf("metadata: recovery note reports failure: %q", v.LastRecoveryNote)
			}
		}
	}
	for _, t := range v.Tables {
		if err := validateViewTable(t, v.LastFlushedSeq); err != nil {
			return fmt.Errorf("metadata: table %d metadata is invalid: %w", t.ID, err)
		}
	}

	m.seen = true
	m.lastIncarnation = v.Incarnation
	m.lastGeneration = v.ManifestGeneration
	m.lastFlushed = v.LastFlushedSeq
	m.lastApplied = v.LastAppliedSeq
	m.lastDurable = v.LastDurableSeq
	m.lastIndex = v.AppliedIndex
	return nil
}

// ChecksumsInvariant validates the structural on-disk view exposed after
// recovery: manifest generation, table ordering and metadata, WAL metadata,
// and allocation counters.
type ChecksumsInvariant struct {
	id     sim.NodeID
	source ViewSource
}

// NewChecksumsInvariant returns the on-disk consistency invariant.
func NewChecksumsInvariant(id sim.NodeID) *ChecksumsInvariant {
	return NewChecksumsInvariantWithSource(id, liveStorageView)
}

// NewChecksumsInvariantWithSource returns the invariant backed by a custom
// view source.
func NewChecksumsInvariantWithSource(id sim.NodeID, source ViewSource) *ChecksumsInvariant {
	if source == nil {
		panic("storage: nil checksum view source")
	}
	return &ChecksumsInvariant{id: id, source: source}
}

func (c *ChecksumsInvariant) Name() string { return "storage.checksums" }

func (c *ChecksumsInvariant) Check(s *sim.Sim) error {
	v, ok := c.source(s, c.id)
	if !ok || v.Recovering {
		return nil
	}
	if v.ManifestGeneration < 1 {
		return fmt.Errorf("checksums: node %d is live without a committed manifest generation", c.id)
	}
	if v.NextSSTID < 1 || v.NextWALID < 1 {
		return fmt.Errorf("checksums: node %d has non-positive allocation counters sst=%d wal=%d",
			c.id, v.NextSSTID, v.NextWALID)
	}

	lastTableID := uint64(0)
	maxTableSeq := uint64(0)
	for i, t := range v.Tables {
		if i > 0 && t.ID <= lastTableID {
			return fmt.Errorf("checksums: live tables are not strictly ordered by ID at position %d (%d then %d)",
				i, lastTableID, t.ID)
		}
		if err := validateViewTable(t, v.LastFlushedSeq); err != nil {
			return fmt.Errorf("checksums: live table %d metadata is invalid: %w", t.ID, err)
		}
		lastTableID = t.ID
		if t.MaxSeq > maxTableSeq {
			maxTableSeq = t.MaxSeq
		}
	}
	if len(v.Tables) > 0 && v.NextSSTID <= lastTableID {
		return fmt.Errorf("checksums: nextSSTID %d is not above live table ID %d", v.NextSSTID, lastTableID)
	}
	if maxTableSeq > v.LastFlushedSeq {
		return fmt.Errorf("checksums: table max sequence %d exceeds lastFlushedSeq %d",
			maxTableSeq, v.LastFlushedSeq)
	}

	lastWALID := uint64(0)
	for i, w := range v.WAL {
		if i > 0 && w.ID <= lastWALID {
			return fmt.Errorf("checksums: WAL segments are not strictly ordered by ID at position %d (%d then %d)",
				i, lastWALID, w.ID)
		}
		if w.Size > uint64(maxWALSegmentBytes) {
			return fmt.Errorf("checksums: WAL segment %d is %d bytes, maximum %d",
				w.ID, w.Size, maxWALSegmentBytes)
		}
		if w.ValidEnd > w.Size {
			return fmt.Errorf("checksums: WAL segment %d valid end %d exceeds size %d",
				w.ID, w.ValidEnd, w.Size)
		}
		lastWALID = w.ID
	}
	if len(v.WAL) > 0 && v.NextWALID <= lastWALID {
		return fmt.Errorf("checksums: nextWALID %d is not above WAL segment ID %d", v.NextWALID, lastWALID)
	}

	for i := 1; i < len(v.UnknownFiles); i++ {
		if v.UnknownFiles[i-1] >= v.UnknownFiles[i] {
			return fmt.Errorf("checksums: unknown files are not sorted at position %d", i)
		}
	}
	return nil
}

func validateViewTable(t TableInfo, lastFlushed uint64) error {
	lim := defaultLimits()
	if t.ID == 0 {
		return fmt.Errorf("zero ID")
	}
	if t.MinSeq == 0 || t.MaxSeq < t.MinSeq {
		return fmt.Errorf("invalid sequence range [%d,%d]", t.MinSeq, t.MaxSeq)
	}
	if t.MaxSeq > lastFlushed {
		return fmt.Errorf("max sequence %d exceeds lastFlushedSeq %d", t.MaxSeq, lastFlushed)
	}
	if t.EntryCount == 0 {
		return fmt.Errorf("zero entries")
	}
	if t.TombstoneCount > t.EntryCount {
		return fmt.Errorf("%d tombstones for %d entries", t.TombstoneCount, t.EntryCount)
	}
	if t.FileSize == 0 {
		return fmt.Errorf("zero file size")
	}
	if len(t.SmallestKey) < 1 || len(t.SmallestKey) > lim.maxKeyBytes {
		return fmt.Errorf("smallest key length %d", len(t.SmallestKey))
	}
	if len(t.LargestKey) < 1 || len(t.LargestKey) > lim.maxKeyBytes {
		return fmt.Errorf("largest key length %d", len(t.LargestKey))
	}
	if bytes.Compare(t.SmallestKey, t.LargestKey) > 0 {
		return fmt.Errorf("smallest key is greater than largest key")
	}
	return nil
}

// ReadChecker is implemented by the scenario's client. The per-step read
// invariant reports the client's first read-consistency or protocol error.
type ReadChecker interface {
	CheckRead() error
}

// ReadInvariant checks the client's recorded read result after every event.
type ReadInvariant struct {
	checker ReadChecker
}

// NewReadInvariant returns the get-consistency invariant.
func NewReadInvariant(checker ReadChecker) *ReadInvariant {
	if checker == nil {
		panic("storage: nil read checker")
	}
	return &ReadInvariant{checker: checker}
}

func (r *ReadInvariant) Name() string { return "storage.reads" }

func (r *ReadInvariant) Check(*sim.Sim) error { return r.checker.CheckRead() }
