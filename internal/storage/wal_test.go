package storage

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"strings"
	"testing"
)

func testLimits() limits { return defaultLimits() }

func resignFrame(frame []byte) []byte {
	out := cloneValue(frame)
	binary.BigEndian.PutUint32(out[len(out)-4:], crc32.ChecksumIEEE(out[:len(out)-4]))
	return out
}

func TestWALRecordRoundTrip(t *testing.T) {
	batch := Batch{
		AppliedIndex: 7,
		Ops: []Op{
			{Kind: OpPut, Key: []byte("alpha"), Value: []byte("one")},
			{Kind: OpPut, Key: []byte("empty"), Value: []byte{}},
			{Kind: OpDelete, Key: []byte("gone")},
		},
	}
	frame, err := encodeWALRecord(3, batch, testLimits())
	if err != nil {
		t.Fatalf("encodeWALRecord: %v", err)
	}
	if got := string(frame[0:4]); got != walMagic {
		t.Fatalf("magic = %q, want %q", got, walMagic)
	}
	if got := binary.BigEndian.Uint16(frame[4:6]); got != walVersion {
		t.Fatalf("version = %d, want %d", got, walVersion)
	}
	if got := binary.BigEndian.Uint16(frame[6:8]); got != walFlagBatch {
		t.Fatalf("flags = %#x, want %#x", got, walFlagBatch)
	}
	if got := binary.BigEndian.Uint32(frame[len(frame)-4:]); got != crc32.ChecksumIEEE(frame[:len(frame)-4]) {
		t.Fatalf("crc = %#x, want %#x", got, crc32.ChecksumIEEE(frame[:len(frame)-4]))
	}

	rec, err := decodeWALRecord(frame, testLimits())
	if err != nil {
		t.Fatalf("decodeWALRecord: %v", err)
	}
	if rec.BatchSeq != 3 || rec.AppliedIndex != 7 || rec.Size != len(frame) {
		t.Fatalf("record = seq %d applied %d size %d, want 3/7/%d",
			rec.BatchSeq, rec.AppliedIndex, rec.Size, len(frame))
	}
	if len(rec.Batch.Ops) != 3 {
		t.Fatalf("ops = %d, want 3", len(rec.Batch.Ops))
	}
	if rec.Batch.Ops[1].Value == nil || len(rec.Batch.Ops[1].Value) != 0 {
		t.Fatalf("empty put value = %#v, want non-nil zero-length", rec.Batch.Ops[1].Value)
	}
	if rec.Batch.Ops[2].Value != nil {
		t.Fatalf("delete value = %#v, want nil", rec.Batch.Ops[2].Value)
	}

	scan := scanWAL(frame, 0, 0, testLimits())
	if scan.Invalid || scan.ValidEnd != len(frame) || len(scan.Records) != 1 {
		t.Fatalf("scan = %+v, want one clean record", scan)
	}
	if scan.LastSeq != 3 || scan.MaxApplied != 7 {
		t.Fatalf("scan seq/applied = %d/%d, want 3/7", scan.LastSeq, scan.MaxApplied)
	}
}

func TestWALRecordRejectsInvalidBatches(t *testing.T) {
	tooMany := make([]Op, globalMaxBatchOps+1)
	for i := range tooMany {
		tooMany[i] = putOp("k", "v")
	}
	bigValue := make([]byte, globalMaxValueBytes+1)
	bigPayload := make([]Op, 0, 20)
	for i := 0; i < 20; i++ {
		bigPayload = append(bigPayload, Op{Kind: OpPut, Key: []byte("k"), Value: bigValue})
	}
	cases := []struct {
		name  string
		batch Batch
	}{
		{"no ops", Batch{}},
		{"too many ops", Batch{Ops: tooMany}},
		{"empty key", Batch{Ops: []Op{{Kind: OpPut, Key: nil, Value: []byte("v")}}}},
		{"oversize key", Batch{Ops: []Op{{Kind: OpPut, Key: make([]byte, globalMaxKeyBytes+1), Value: []byte("v")}}}},
		{"oversize value", Batch{Ops: []Op{{Kind: OpPut, Key: []byte("k"), Value: bigValue}}}},
		{"unknown kind", Batch{Ops: []Op{{Kind: OpKind(9), Key: []byte("k")}}}},
		{"delete with value", Batch{Ops: []Op{{Kind: OpDelete, Key: []byte("k"), Value: []byte("v")}}}},
		{"oversize payload", Batch{Ops: bigPayload}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := encodeWALRecord(1, tc.batch, testLimits()); err == nil {
				t.Fatalf("encodeWALRecord accepted an invalid batch")
			}
			if err := validateBatch(tc.batch, testLimits()); err == nil {
				t.Fatalf("validateBatch accepted an invalid batch")
			}
		})
	}
	if _, err := encodeWALRecord(0, Batch{Ops: []Op{putOp("a", "b")}}, testLimits()); err == nil {
		t.Fatalf("encodeWALRecord accepted sequence zero")
	}
}

func TestWALRecordRejectsBadCRC(t *testing.T) {
	frame, err := encodeWALRecord(1, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	if err != nil {
		t.Fatal(err)
	}
	frame[20] ^= 0xff
	_, err = decodeWALRecord(frame, testLimits())
	if err == nil || !strings.Contains(err.Error(), "crc32") {
		t.Fatalf("decode error = %v, want crc32 failure", err)
	}
}

func TestWALRecordRejectsBadHeader(t *testing.T) {
	base, err := encodeWALRecord(1, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		edit func([]byte) []byte
		want string
	}{
		{"magic", func(b []byte) []byte { b[0] = 'X'; return b }, "magic"},
		{"version", func(b []byte) []byte { binary.BigEndian.PutUint16(b[4:6], 2); return b }, "version"},
		{"flags", func(b []byte) []byte { binary.BigEndian.PutUint16(b[6:8], 0); return b }, "flags"},
		{"length", func(b []byte) []byte {
			binary.BigEndian.PutUint32(b[8:12], maxWALPayload+1)
			return b
		}, "payload length"},
		{"short frame", func(b []byte) []byte { return b[:len(b)-1] }, "bytes"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			frame := tc.edit(cloneValue(base))
			_, err := decodeWALRecord(frame, testLimits())
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("decode error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestWALRecordRejectsBadPayload(t *testing.T) {
	frame, err := encodeWALRecord(1, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	if err != nil {
		t.Fatal(err)
	}
	// Header 12 + payload prefix 20 => first op kind.
	badOp := cloneValue(frame)
	badOp[32] = 9
	badOp = resignFrame(badOp)
	if _, err := decodeWALRecord(badOp, testLimits()); err == nil ||
		!strings.Contains(err.Error(), "unknown kind") {
		t.Fatalf("bad op error = %v, want unknown kind", err)
	}

	// Insert a trailing payload byte, adjust the length, and re-sign.
	trailing := make([]byte, 0, len(frame)+1)
	trailing = append(trailing, frame[:len(frame)-4]...)
	trailing = append(trailing, 0xaa)
	trailing = append(trailing, frame[len(frame)-4:]...)
	binary.BigEndian.PutUint32(trailing[8:12], binary.BigEndian.Uint32(trailing[8:12])+1)
	trailing = resignFrame(trailing)
	if _, err := decodeWALRecord(trailing, testLimits()); err == nil ||
		!strings.Contains(err.Error(), "trailing") {
		t.Fatalf("trailing payload error = %v, want trailing bytes", err)
	}
}

func TestWALScanClean(t *testing.T) {
	var data []byte
	for i := uint64(1); i <= 2; i++ {
		frame, err := encodeWALRecord(i, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
		if err != nil {
			t.Fatal(err)
		}
		data = append(data, frame...)
	}
	scan := scanWAL(data, 0, 0, testLimits())
	if scan.Invalid || scan.Hard || scan.ValidEnd != len(data) || len(scan.Records) != 2 {
		t.Fatalf("scan = %+v, want two clean records", scan)
	}
	if scan.LastSeq != 2 {
		t.Fatalf("last seq = %d, want 2", scan.LastSeq)
	}
}

func TestWALScanTornHeader(t *testing.T) {
	frame, _ := encodeWALRecord(1, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	data := append(cloneValue(frame), []byte("torn")...)
	scan := scanWAL(data, 0, 0, testLimits())
	if !scan.Invalid || scan.Hard || scan.ValidEnd != len(frame) || len(scan.Records) != 1 {
		t.Fatalf("scan = %+v, want a truncatable torn header", scan)
	}
	if scan.Reason != "unexpected EOF" {
		t.Fatalf("reason = %q, want unexpected EOF", scan.Reason)
	}
}

func TestWALScanTornPayload(t *testing.T) {
	frame, _ := encodeWALRecord(1, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	scan := scanWAL(frame[:len(frame)-3], 0, 0, testLimits())
	if !scan.Invalid || scan.Hard || scan.ValidEnd != 0 || len(scan.Records) != 0 {
		t.Fatalf("scan = %+v, want a truncatable torn payload", scan)
	}
	if scan.Reason != "unexpected EOF" {
		t.Fatalf("reason = %q, want unexpected EOF", scan.Reason)
	}
}

func TestWALScanBadCRC(t *testing.T) {
	frame, _ := encodeWALRecord(1, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	frame[20] ^= 0xff
	scan := scanWAL(frame, 0, 0, testLimits())
	if !scan.Invalid || scan.Hard || scan.ValidEnd != 0 {
		t.Fatalf("scan = %+v, want a truncatable bad CRC", scan)
	}
	if !strings.Contains(scan.Reason, "crc32") {
		t.Fatalf("reason = %q, want crc32", scan.Reason)
	}
}

func TestWALScanBadMagic(t *testing.T) {
	frame, _ := encodeWALRecord(1, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	frame[0] = 'X'
	scan := scanWAL(frame, 0, 0, testLimits())
	if !scan.Invalid || scan.Reason != "bad magic" {
		t.Fatalf("scan = %+v, want bad magic", scan)
	}
}

func TestWALScanStopsAtFirstInvalid(t *testing.T) {
	first, _ := encodeWALRecord(1, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	second, _ := encodeWALRecord(2, Batch{Ops: []Op{putOp("b", "2")}}, testLimits())
	third, _ := encodeWALRecord(3, Batch{Ops: []Op{putOp("c", "3")}}, testLimits())
	second[20] ^= 0xff
	data := append(append(cloneValue(first), second...), third...)
	scan := scanWAL(data, 0, 0, testLimits())
	if !scan.Invalid || scan.ValidEnd != len(first) || len(scan.Records) != 1 {
		t.Fatalf("scan = %+v, want only the first record", scan)
	}
}

func TestWALScanHardSequenceRegression(t *testing.T) {
	first, _ := encodeWALRecord(2, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	second, _ := encodeWALRecord(1, Batch{Ops: []Op{putOp("b", "2")}}, testLimits())
	scan := scanWAL(append(cloneValue(first), second...), 0, 0, testLimits())
	if !scan.Invalid || !scan.Hard {
		t.Fatalf("scan = %+v, want a hard sequence regression", scan)
	}
	if !strings.Contains(scan.Reason, "batch sequence") {
		t.Fatalf("reason = %q, want batch sequence", scan.Reason)
	}
}

func TestWALScanHardAppliedIndexRegression(t *testing.T) {
	first, _ := encodeWALRecord(1, Batch{AppliedIndex: 5, Ops: []Op{putOp("a", "1")}}, testLimits())
	second, _ := encodeWALRecord(2, Batch{AppliedIndex: 4, Ops: []Op{putOp("b", "2")}}, testLimits())
	scan := scanWAL(append(cloneValue(first), second...), 0, 0, testLimits())
	if !scan.Invalid || !scan.Hard {
		t.Fatalf("scan = %+v, want a hard applied-index regression", scan)
	}
	if !strings.Contains(scan.Reason, "applied index") {
		t.Fatalf("reason = %q, want applied index", scan.Reason)
	}
}

func TestWALScanCrossSegmentRegression(t *testing.T) {
	frame, _ := encodeWALRecord(1, Batch{Ops: []Op{putOp("a", "1")}}, testLimits())
	scan := scanWAL(frame, 1, 0, testLimits())
	if !scan.Invalid || !scan.Hard {
		t.Fatalf("scan = %+v, want a hard cross-segment regression", scan)
	}
}

func TestWALSegmentNames(t *testing.T) {
	cases := []struct {
		id   uint64
		name string
	}{
		{1, "wal-000001.log"},
		{42, "wal-000042.log"},
		{999999, "wal-999999.log"},
		{1000000, "wal-1000000.log"},
	}
	for _, tc := range cases {
		name := walSegmentName(tc.id)
		if name != tc.name {
			t.Fatalf("walSegmentName(%d) = %q, want %q", tc.id, name, tc.name)
		}
		id, matched, err := parseWALSegmentName(name)
		if err != nil || !matched || id != tc.id {
			t.Fatalf("parseWALSegmentName(%q) = %d/%v/%v, want %d", name, id, matched, err, tc.id)
		}
	}

	malformed := []string{
		"wal-.log",
		"wal-000000.log",
		"wal-1.log",
		"wal-0000001.log",
		"wal-abc.log",
		"wal-notes",
		"wal-000001.log.bak",
	}
	for _, name := range malformed {
		if _, matched, err := parseWALSegmentName(name); !matched || err == nil {
			t.Fatalf("parseWALSegmentName(%q) = matched=%v err=%v, want malformed", name, matched, err)
		}
	}
	if _, matched, err := parseWALSegmentName("raft.log"); matched || err != nil {
		t.Fatalf("parseWALSegmentName(raft.log) = matched=%v err=%v, want no match", matched, err)
	}
	if id, matched, err := parseSSTableName("sst-000007.sst"); err != nil || !matched || id != 7 {
		t.Fatalf("parseSSTableName = %d/%v/%v, want 7", id, matched, err)
	}
}

func TestWALScanEmpty(t *testing.T) {
	scan := scanWAL(nil, 3, 5, testLimits())
	if scan.Invalid || scan.ValidEnd != 0 || scan.LastSeq != 3 || scan.MaxApplied != 5 {
		t.Fatalf("empty scan = %+v, want clean with carried state", scan)
	}
}

func TestWALScanMultipleOpsRoundTrip(t *testing.T) {
	batch := Batch{Ops: []Op{putOp("a", "1"), deleteOp("b"), putOp("c", "")}}
	frame, err := encodeWALRecord(1, batch, testLimits())
	if err != nil {
		t.Fatal(err)
	}
	scan := scanWAL(frame, 0, 0, testLimits())
	if scan.Invalid || len(scan.Records) != 1 {
		t.Fatalf("scan = %+v, want one record", scan)
	}
	got := scan.Records[0].Batch.Ops
	if len(got) != 3 || !bytes.Equal(got[0].Key, []byte("a")) ||
		!bytes.Equal(got[1].Key, []byte("b")) || !bytes.Equal(got[2].Key, []byte("c")) {
		t.Fatalf("ops = %+v, want a,b,c", got)
	}
}
