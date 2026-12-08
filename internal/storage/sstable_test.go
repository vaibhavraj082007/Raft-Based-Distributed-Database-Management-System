package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"strings"
	"testing"
)

func testTableEntries(count, valueSize int) []memEntry {
	out := make([]memEntry, count)
	for i := 0; i < count; i++ {
		key := []byte(fmt.Sprintf("key-%04d", i))
		var value []byte
		switch i % 7 {
		case 0:
			value = nil
		case 1:
			value = make([]byte, 0)
		default:
			value = bytes.Repeat([]byte{byte('a' + i%26)}, valueSize)
		}
		out[i] = memEntry{key: key, value: value, seq: uint64(i + 1)}
	}
	return out
}

func TestSSTableRoundTrip(t *testing.T) {
	entries := testTableEntries(80, 200)
	data, info, err := encodeSSTable(7, entries, defaultLimits())
	if err != nil {
		t.Fatalf("encodeSSTable: %v", err)
	}
	if info.ID != 7 || info.EntryCount != uint32(len(entries)) || info.FileSize != uint64(len(data)) {
		t.Fatalf("info = %+v", info)
	}
	if info.MinSeq != 1 || info.MaxSeq != uint64(len(entries)) {
		t.Fatalf("sequence range = [%d,%d]", info.MinSeq, info.MaxSeq)
	}
	if string(info.SmallestKey) != "key-0000" || string(info.LargestKey) != "key-0079" {
		t.Fatalf("key range = %q..%q", info.SmallestKey, info.LargestKey)
	}
	wantTombstones := uint32(0)
	for _, e := range entries {
		if e.value == nil {
			wantTombstones++
		}
	}
	if info.TombstoneCount != wantTombstones {
		t.Fatalf("tombstones = %d, want %d", info.TombstoneCount, wantTombstones)
	}
	if info.ContentHash != contentHash64(entries) {
		t.Fatalf("content hash mismatch")
	}

	gotInfo, gotEntries, err := decodeSSTable(data, defaultLimits())
	if err != nil {
		t.Fatalf("decodeSSTable: %v", err)
	}
	if !tableInfoEqual(gotInfo, info) {
		t.Fatalf("decoded info = %+v, want %+v", gotInfo, info)
	}
	if len(gotEntries) != len(entries) {
		t.Fatalf("decoded %d entries, want %d", len(gotEntries), len(entries))
	}
	for i := range entries {
		if !bytes.Equal(gotEntries[i].key, entries[i].key) || gotEntries[i].seq != entries[i].seq {
			t.Fatalf("entry %d = %+v, want %+v", i, gotEntries[i], entries[i])
		}
		if (gotEntries[i].value == nil) != (entries[i].value == nil) ||
			!bytes.Equal(gotEntries[i].value, entries[i].value) {
			t.Fatalf("entry %d value = %v, want %v", i, gotEntries[i].value, entries[i].value)
		}
	}
}

func TestSSTableMultipleBlocksAndLookup(t *testing.T) {
	entries := testTableEntries(200, 50)
	data, _, err := encodeSSTable(1, entries, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	info, gotEntries, err := decodeSSTable(data, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	table := &tableState{info: info, entries: gotEntries}
	for _, want := range []int{0, 1, 2, 99, 198, 199} {
		e, ok := tableGet(table, entries[want].key)
		if !ok || e.seq != entries[want].seq || (e.value == nil) != (entries[want].value == nil) {
			t.Fatalf("tableGet(%q) = %+v/%v, want %+v", entries[want].key, e, ok, entries[want])
		}
	}
	if _, ok := tableGet(table, []byte("absent")); ok {
		t.Fatalf("tableGet(absent) found a key")
	}
}

func TestSSTableRejectsInvalidEntries(t *testing.T) {
	cases := []struct {
		name    string
		entries []memEntry
	}{
		{"empty", nil},
		{"zero key", []memEntry{{key: nil, value: []byte("v"), seq: 1}}},
		{"duplicate key", []memEntry{
			{key: []byte("a"), value: []byte("1"), seq: 1},
			{key: []byte("a"), value: []byte("2"), seq: 2},
		}},
		{"unsorted keys", []memEntry{
			{key: []byte("b"), value: []byte("1"), seq: 1},
			{key: []byte("a"), value: []byte("2"), seq: 2},
		}},
		{"zero sequence", []memEntry{{key: []byte("a"), value: []byte("1")}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := encodeSSTable(1, tc.entries, defaultLimits()); err == nil {
				t.Fatalf("encodeSSTable accepted %s", tc.name)
			}
		})
	}
}

func tableHeaderLenForTest(t *testing.T, data []byte) int {
	t.Helper()
	small := int(binary.BigEndian.Uint32(data[48:52]))
	large := int(binary.BigEndian.Uint32(data[52:56]))
	return sstHeaderFixed + small + large + 8 + 4 + 4
}

func tableIndexOffsetForTest(t *testing.T, data []byte) int {
	t.Helper()
	small := int(binary.BigEndian.Uint32(data[48:52]))
	large := int(binary.BigEndian.Uint32(data[52:56]))
	off := sstHeaderFixed + small + large
	return int(binary.BigEndian.Uint64(data[off : off+8]))
}

func TestSSTableRejectsBadHeaderCRC(t *testing.T) {
	data, _, err := encodeSSTable(1, testTableEntries(4, 10), defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	data[9] ^= 0xff
	if _, _, err := decodeSSTable(data, defaultLimits()); err == nil || !strings.Contains(err.Error(), "header crc32") {
		t.Fatalf("decodeSSTable(bad header crc) = %v, want header crc error", err)
	}
}

func TestSSTableRejectsBadBlockCRC(t *testing.T) {
	data, _, err := encodeSSTable(1, testTableEntries(4, 10), defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	headerLen := tableHeaderLenForTest(t, data)
	data[headerLen+6] ^= 0xff
	if _, _, err := decodeSSTable(data, defaultLimits()); err == nil || !strings.Contains(err.Error(), "block 0 crc32") {
		t.Fatalf("decodeSSTable(bad block crc) = %v, want block crc error", err)
	}
}

func TestSSTableRejectsBadIndexCRC(t *testing.T) {
	data, _, err := encodeSSTable(1, testTableEntries(4, 10), defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	indexOff := tableIndexOffsetForTest(t, data)
	data[indexOff+5] ^= 0xff
	if _, _, err := decodeSSTable(data, defaultLimits()); err == nil || !strings.Contains(err.Error(), "index crc32") {
		t.Fatalf("decodeSSTable(bad index crc) = %v, want index crc error", err)
	}
}

func TestSSTableRejectsContentHashMismatch(t *testing.T) {
	data, _, err := encodeSSTable(1, []memEntry{{key: []byte("a"), value: []byte("value"), seq: 1}}, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	headerLen := tableHeaderLenForTest(t, data)
	indexOff := tableIndexOffsetForTest(t, data)
	// Mutate the value inside the single data block, then repair the block CRC
	// so the content hash is the only remaining mismatch. The entry layout is
	// count(4), keyLen(4), key(1), kind(1), seq(8), valLen(4), value.
	data[headerLen+4+4+1+1+8+4] ^= 0x01
	binary.BigEndian.PutUint32(data[indexOff-4:indexOff],
		crc32.ChecksumIEEE(data[headerLen:indexOff-4]))
	if _, _, err := decodeSSTable(data, defaultLimits()); err == nil || !strings.Contains(err.Error(), "content hash") {
		t.Fatalf("decodeSSTable(content hash) = %v, want content hash error", err)
	}
}

func TestSSTableRejectsTruncated(t *testing.T) {
	data, _, err := encodeSSTable(1, testTableEntries(4, 10), defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := decodeSSTable(data[:len(data)-1], defaultLimits()); err == nil {
		t.Fatalf("decodeSSTable accepted a truncated table")
	}
	if _, _, err := decodeSSTable(nil, defaultLimits()); err == nil {
		t.Fatalf("decodeSSTable accepted an empty table")
	}
}

func TestSSTableRejectsDuplicateKeyAtDecode(t *testing.T) {
	// Two single-entry tables cannot be merged by the encoder, so this test
	// proves the decoder's uniqueness check on a hand-built table.
	entries := []memEntry{
		{key: []byte("a"), value: []byte("1"), seq: 1},
		{key: []byte("a"), value: []byte("1"), seq: 1},
	}
	data, _, err := encodeSSTableRawForTest(1, entries)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := decodeSSTable(data, defaultLimits()); err == nil || !strings.Contains(err.Error(), "duplicate key") {
		t.Fatalf("decodeSSTable(duplicate) = %v, want duplicate key error", err)
	}
}

func TestSSTableRejectsUnsortedKeysAtDecode(t *testing.T) {
	entries := []memEntry{
		{key: []byte("b"), value: []byte("1"), seq: 1},
		{key: []byte("a"), value: []byte("2"), seq: 2},
	}
	data, _, err := encodeSSTableRawForTest(1, entries)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := decodeSSTable(data, defaultLimits()); err == nil || !strings.Contains(err.Error(), "not sorted") {
		t.Fatalf("decodeSSTable(unsorted) = %v, want sorted-key error", err)
	}
}

// encodeSSTableRawForTest builds the canonical table layout without the
// encoder's sorted/unique validation, so decoder checks can be exercised.
func encodeSSTableRawForTest(id uint64, entries []memEntry) ([]byte, TableInfo, error) {
	if len(entries) == 0 {
		return nil, TableInfo{}, fmt.Errorf("empty")
	}
	smallest := entries[0].key
	largest := entries[0].key
	minSeq, maxSeq := entries[0].seq, entries[0].seq
	tombstones := uint32(0)
	for _, e := range entries {
		if bytes.Compare(e.key, smallest) < 0 {
			smallest = e.key
		}
		if bytes.Compare(e.key, largest) > 0 {
			largest = e.key
		}
		if e.seq < minSeq {
			minSeq = e.seq
		}
		if e.seq > maxSeq {
			maxSeq = e.seq
		}
		if e.value == nil {
			tombstones++
		}
	}
	headerLen := sstHeaderFixed + len(smallest) + len(largest) + 8 + 4 + 4
	block := encodeTableBlock(entries)
	index := appendU32(nil, 1)
	index = appendU32(index, uint32(len(entries[0].key)))
	index = append(index, entries[0].key...)
	index = appendU64(index, uint64(headerLen))
	index = appendU32(index, uint32(len(block)))
	index = appendU32(index, uint32(len(entries)))
	index = appendU32(index, crc32.ChecksumIEEE(index))
	header := make([]byte, 0, headerLen)
	header = append(header, sstMagic...)
	header = appendU16(header, sstVersion)
	header = appendU16(header, 0)
	header = appendU64(header, id)
	header = appendU64(header, minSeq)
	header = appendU64(header, maxSeq)
	header = appendU64(header, contentHash64(entries))
	header = appendU32(header, uint32(len(entries)))
	header = appendU32(header, 1)
	header = appendU32(header, uint32(len(smallest)))
	header = appendU32(header, uint32(len(largest)))
	header = append(header, smallest...)
	header = append(header, largest...)
	header = appendU64(header, uint64(headerLen+len(block)))
	header = appendU32(header, uint32(len(index)))
	header = appendU32(header, crc32.ChecksumIEEE(header))
	out := append(header, block...)
	out = append(out, index...)
	info := TableInfo{ID: id, MinSeq: minSeq, MaxSeq: maxSeq, EntryCount: uint32(len(entries)),
		TombstoneCount: tombstones, FileSize: uint64(len(out)), ContentHash: contentHash64(entries),
		SmallestKey: cloneValue(smallest), LargestKey: cloneValue(largest)}
	return out, info, nil
}
