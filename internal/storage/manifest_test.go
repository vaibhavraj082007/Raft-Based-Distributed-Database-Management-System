package storage

import (
	"encoding/binary"
	"hash/crc32"
	"strings"
	"testing"
)

func testSSTableInfo(t *testing.T, id uint64, entries []memEntry) TableInfo {
	t.Helper()
	_, info, err := encodeSSTable(id, entries, defaultLimits())
	if err != nil {
		t.Fatalf("encodeSSTable(%d): %v", id, err)
	}
	return info
}

func rewriteManifestCRC(data []byte) []byte {
	out := cloneValue(data)
	binary.BigEndian.PutUint32(out[len(out)-4:], crc32.ChecksumIEEE(out[:len(out)-4]))
	return out
}

func TestManifestRoundTrip(t *testing.T) {
	one := testSSTableInfo(t, 1, []memEntry{
		{key: []byte("a"), value: []byte("1"), seq: 1},
		{key: []byte("b"), value: nil, seq: 2},
	})
	two := testSSTableInfo(t, 2, []memEntry{
		{key: []byte("c"), value: make([]byte, 0), seq: 3},
	})
	m := manifestState{
		Generation:     4,
		LastFlushedSeq: 3,
		AppliedIndex:   12,
		NextSSTID:      3,
		NextWALID:      9,
		Tables:         []TableInfo{one, two},
	}
	data, err := encodeManifest(m, defaultLimits())
	if err != nil {
		t.Fatalf("encodeManifest: %v", err)
	}
	got, err := decodeManifest(data, defaultLimits())
	if err != nil {
		t.Fatalf("decodeManifest: %v", err)
	}
	if got.Generation != m.Generation || got.LastFlushedSeq != m.LastFlushedSeq ||
		got.AppliedIndex != m.AppliedIndex || got.NextSSTID != m.NextSSTID || got.NextWALID != m.NextWALID {
		t.Fatalf("manifest header mismatch: got %+v want %+v", got, m)
	}
	if len(got.Tables) != 2 || !tableInfoEqual(got.Tables[0], one) || !tableInfoEqual(got.Tables[1], two) {
		t.Fatalf("manifest tables mismatch: got %+v", got.Tables)
	}
	if !strings.HasPrefix(string(data), manifestMagic) {
		t.Fatalf("manifest magic = %q", data[:4])
	}
}

func TestManifestRejectsBadCRC(t *testing.T) {
	m := manifestState{Generation: 1, NextSSTID: 1, NextWALID: 1}
	data, err := encodeManifest(m, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if _, err := decodeManifest(data, defaultLimits()); err == nil || !strings.Contains(err.Error(), "crc32") {
		t.Fatalf("decodeManifest(bad crc) = %v, want crc error", err)
	}
}

func TestManifestRejectsInvalidFields(t *testing.T) {
	info := testSSTableInfo(t, 2, []memEntry{{key: []byte("a"), value: []byte("1"), seq: 2}})
	base := manifestState{
		Generation:     1,
		LastFlushedSeq: 2,
		NextSSTID:      3,
		NextWALID:      1,
		Tables:         []TableInfo{info},
	}
	if _, err := encodeManifest(base, defaultLimits()); err != nil {
		t.Fatalf("valid manifest rejected: %v", err)
	}
	cases := []struct {
		name string
		m    manifestState
	}{
		{"zero generation", manifestState{Generation: 0, NextSSTID: 1, NextWALID: 1}},
		{"zero next SST", manifestState{Generation: 1, NextSSTID: 0, NextWALID: 1}},
		{"zero next WAL", manifestState{Generation: 1, NextSSTID: 1, NextWALID: 0}},
		{"next SST not above table", withManifest(base, func(m *manifestState) { m.NextSSTID = 2 })},
		{"unsorted tables", withManifest(base, func(m *manifestState) {
			other := cloneTableInfo(info)
			other.ID = 1
			other.SmallestKey = []byte("b")
			other.LargestKey = []byte("b")
			m.Tables = []TableInfo{info, other}
		})},
		{"watermark below table", withManifest(base, func(m *manifestState) { m.LastFlushedSeq = 1 })},
		{"zero entry count", withManifest(base, func(m *manifestState) { m.Tables[0].EntryCount = 0 })},
		{"too many tombstones", withManifest(base, func(m *manifestState) { m.Tables[0].TombstoneCount = 2 })},
		{"zero file size", withManifest(base, func(m *manifestState) { m.Tables[0].FileSize = 0 })},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := encodeManifest(tc.m, defaultLimits()); err == nil {
				t.Fatalf("encodeManifest accepted %s", tc.name)
			}
		})
	}
}

func withManifest(m manifestState, edit func(*manifestState)) manifestState {
	m.Tables = append([]TableInfo(nil), m.Tables...)
	for i := range m.Tables {
		m.Tables[i] = cloneTableInfo(m.Tables[i])
	}
	edit(&m)
	return m
}

func TestManifestDecodeRejectsBadGeneration(t *testing.T) {
	data, err := encodeManifest(manifestState{Generation: 1, NextSSTID: 1, NextWALID: 1}, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint64(data[8:16], 0)
	data = rewriteManifestCRC(data)
	if _, err := decodeManifest(data, defaultLimits()); err == nil || !strings.Contains(err.Error(), "generation") {
		t.Fatalf("decodeManifest(generation 0) = %v, want generation error", err)
	}
}

func TestManifestDecodeRejectsTrailingAndTruncatedBytes(t *testing.T) {
	data, err := encodeManifest(manifestState{Generation: 1, NextSSTID: 1, NextWALID: 1}, defaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	withTrailing := append(cloneValue(data), 0xaa)
	if _, err := decodeManifest(withTrailing, defaultLimits()); err == nil {
		t.Fatalf("decodeManifest accepted trailing bytes")
	}
	if _, err := decodeManifest(data[:len(data)-1], defaultLimits()); err == nil {
		t.Fatalf("decodeManifest accepted a truncated manifest")
	}
}
