package storage

import (
	"bytes"
	"sort"
)

// memEntry is one sorted-memtable record. value == nil is a tombstone;
// a non-nil zero-length value is a live empty value.
type memEntry struct {
	key   []byte
	value []byte
	seq   uint64
}

// memtable is a deterministic sorted key/value state. Stage 3A uses it as the
// WAL-replayed state; Stage 3B extends the same type with active/immutable
// lifecycle and flush accounting.
type memtable struct {
	entries    []memEntry
	nbytes     int
	tombstones int
}

func newMemtable() *memtable {
	return &memtable{}
}

func memEntryBytes(key, value []byte) int {
	return len(key) + len(value) + 32
}

// upsert inserts or replaces key, preserving nil-vs-empty value semantics.
// Keys are unique and the slice remains sorted by key.
func (m *memtable) upsert(key, value []byte, seq uint64) {
	i := sort.Search(len(m.entries), func(i int) bool {
		return bytes.Compare(m.entries[i].key, key) >= 0
	})
	if i < len(m.entries) && bytes.Equal(m.entries[i].key, key) {
		old := m.entries[i]
		m.nbytes -= memEntryBytes(old.key, old.value)
		if old.value == nil {
			m.tombstones--
		}
		m.entries[i] = memEntry{key: cloneValue(key), value: cloneValue(value), seq: seq}
		m.nbytes += memEntryBytes(key, value)
		if value == nil {
			m.tombstones++
		}
		return
	}
	m.entries = append(m.entries, memEntry{})
	copy(m.entries[i+1:], m.entries[i:])
	m.entries[i] = memEntry{key: cloneValue(key), value: cloneValue(value), seq: seq}
	m.nbytes += memEntryBytes(key, value)
	if value == nil {
		m.tombstones++
	}
}

// get returns the current entry for key, if present. Tombstones are returned
// as found entries with a nil Value; callers decide how to interpret them.
func (m *memtable) get(key []byte) (memEntry, bool) {
	i := sort.Search(len(m.entries), func(i int) bool {
		return bytes.Compare(m.entries[i].key, key) >= 0
	})
	if i < len(m.entries) && bytes.Equal(m.entries[i].key, key) {
		return m.entries[i], true
	}
	return memEntry{}, false
}

func (m *memtable) entryCount() int     { return len(m.entries) }
func (m *memtable) sizeBytes() int      { return m.nbytes }
func (m *memtable) tombstoneCount() int { return m.tombstones }

// clear empties the memtable without discarding its allocation.
func (m *memtable) clear() {
	m.entries = m.entries[:0]
	m.nbytes = 0
	m.tombstones = 0
}

// cloneEntries returns a deep copy of the entries in key order.
func (m *memtable) cloneEntries() []memEntry {
	out := make([]memEntry, len(m.entries))
	for i, e := range m.entries {
		out[i] = memEntry{key: cloneValue(e.key), value: cloneValue(e.value), seq: e.seq}
	}
	return out
}
