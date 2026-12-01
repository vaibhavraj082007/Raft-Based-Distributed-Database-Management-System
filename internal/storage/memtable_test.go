package storage

import (
	"bytes"
	"testing"
)

func TestMemtableSortedUpsert(t *testing.T) {
	m := newMemtable()
	m.upsert([]byte("c"), []byte("3"), 1)
	m.upsert([]byte("a"), []byte("1"), 2)
	m.upsert([]byte("b"), []byte("2"), 3)
	if got := []string{
		string(m.entries[0].key), string(m.entries[1].key), string(m.entries[2].key),
	}; got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Fatalf("keys = %v, want a,b,c", got)
	}
	m.upsert([]byte("b"), []byte("two"), 4)
	if m.entryCount() != 3 {
		t.Fatalf("entry count = %d, want 3", m.entryCount())
	}
	e, ok := m.get([]byte("b"))
	if !ok || string(e.value) != "two" || e.seq != 4 {
		t.Fatalf("get(b) = %+v/%v, want two/4", e, ok)
	}
	if _, ok := m.get([]byte("z")); ok {
		t.Fatalf("get(z) found a missing key")
	}
}

func TestMemtableTombstoneAndEmptyValue(t *testing.T) {
	m := newMemtable()
	m.upsert([]byte("gone"), nil, 1)
	m.upsert([]byte("empty"), []byte{}, 2)
	if m.tombstoneCount() != 1 {
		t.Fatalf("tombstones = %d, want 1", m.tombstoneCount())
	}
	e, ok := m.get([]byte("gone"))
	if !ok || e.value != nil {
		t.Fatalf("get(gone) = %+v/%v, want a tombstone", e, ok)
	}
	e, ok = m.get([]byte("empty"))
	if !ok || e.value == nil || len(e.value) != 0 {
		t.Fatalf("get(empty) = %#v/%v, want live empty", e.value, ok)
	}
	m.upsert([]byte("gone"), []byte("back"), 3)
	if m.tombstoneCount() != 0 {
		t.Fatalf("tombstones after resurrection = %d, want 0", m.tombstoneCount())
	}
	m.upsert([]byte("empty"), nil, 4)
	if m.tombstoneCount() != 1 {
		t.Fatalf("tombstones after delete = %d, want 1", m.tombstoneCount())
	}
}

func TestMemtableSizeAccounting(t *testing.T) {
	m := newMemtable()
	m.upsert([]byte("a"), []byte("123"), 1)
	if got := m.sizeBytes(); got != 1+3+32 {
		t.Fatalf("size = %d, want %d", got, 1+3+32)
	}
	m.upsert([]byte("a"), []byte("12"), 2)
	if got := m.sizeBytes(); got != 1+2+32 {
		t.Fatalf("size after update = %d, want %d", got, 1+2+32)
	}
	m.upsert([]byte("bb"), nil, 3)
	if got := m.sizeBytes(); got != 1+2+32+2+0+32 {
		t.Fatalf("size after insert = %d, want %d", got, 1+2+32+2+0+32)
	}
	m.clear()
	if m.entryCount() != 0 || m.sizeBytes() != 0 || m.tombstoneCount() != 0 {
		t.Fatalf("clear left entries=%d bytes=%d tombstones=%d",
			m.entryCount(), m.sizeBytes(), m.tombstoneCount())
	}
}

func TestMemtableCloneIsDeep(t *testing.T) {
	m := newMemtable()
	m.upsert([]byte("a"), []byte("1"), 1)
	entries := m.cloneEntries()
	entries[0].key[0] = 'z'
	entries[0].value[0] = '9'
	e, _ := m.get([]byte("a"))
	if !bytes.Equal(e.key, []byte("a")) || !bytes.Equal(e.value, []byte("1")) {
		t.Fatalf("clone aliased memtable storage: %+v", e)
	}
}
