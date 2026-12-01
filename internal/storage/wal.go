package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"strconv"
	"strings"
)

// limits is the per-engine validation envelope shared by the WAL codec and
// the node. It can be narrower than the global format maxima but never wider.
type limits struct {
	maxBatchOps   int
	maxKeyBytes   int
	maxValueBytes int
}

func defaultLimits() limits {
	return limits{
		maxBatchOps:   globalMaxBatchOps,
		maxKeyBytes:   globalMaxKeyBytes,
		maxValueBytes: globalMaxValueBytes,
	}
}

// walRecord is one decoded, self-contained WAL record.
type walRecord struct {
	BatchSeq     uint64
	AppliedIndex uint64
	Batch        Batch
	Size         int
}

// walScan is the result of scanning one segment. Records contains only the
// valid prefix. Invalid is true when the segment ends in a torn or corrupt
// tail; Hard is true when the tail cannot be repaired by truncation (for
// example a non-increasing batch sequence), and Reason is a deterministic
// diagnostic.
type walScan struct {
	Records    []walRecord
	ValidEnd   int
	LastSeq    uint64
	MaxApplied uint64
	Invalid    bool
	Hard       bool
	Reason     string
}

// encodeWALRecord frames one atomic batch:
//
//	0..3   magic "S3WL"
//	4..5   version 1
//	6..7   flags (bit 0 = batch)
//	8..11  payload length
//	12..   payload
//	..     CRC-32 IEEE over all preceding bytes
func encodeWALRecord(seq uint64, batch Batch, lim limits) ([]byte, error) {
	if seq == 0 {
		return nil, fmt.Errorf("batch sequence must be positive")
	}
	if err := validateBatch(batch, lim); err != nil {
		return nil, err
	}
	payload := make([]byte, 0, minWALPayload+len(batch.Ops)*(1+4+lim.maxKeyBytes+4+lim.maxValueBytes))
	payload = appendU64(payload, seq)
	payload = appendU64(payload, batch.AppliedIndex)
	payload = appendU32(payload, uint32(len(batch.Ops)))
	for _, op := range batch.Ops {
		payload = appendWireOp(payload, op)
	}
	if len(payload) > maxWALPayload {
		return nil, fmt.Errorf("batch payload is %d bytes, want at most %d", len(payload), maxWALPayload)
	}

	total := walHeaderLen + len(payload) + walCRCLen
	out := make([]byte, total)
	copy(out[0:4], walMagic)
	binary.BigEndian.PutUint16(out[4:6], walVersion)
	binary.BigEndian.PutUint16(out[6:8], walFlagBatch)
	binary.BigEndian.PutUint32(out[8:12], uint32(len(payload)))
	copy(out[walHeaderLen:], payload)
	binary.BigEndian.PutUint32(out[total-walCRCLen:], crc32.ChecksumIEEE(out[:total-walCRCLen]))
	return out, nil
}

// decodeWALRecord validates and decodes exactly one framed record.
func decodeWALRecord(frame []byte, lim limits) (walRecord, error) {
	if len(frame) < walHeaderLen+walCRCLen {
		return walRecord{}, fmt.Errorf("record is %d bytes, want at least %d",
			len(frame), walHeaderLen+walCRCLen)
	}
	if string(frame[0:4]) != walMagic {
		return walRecord{}, fmt.Errorf("record has bad magic %q", string(frame[0:4]))
	}
	if v := binary.BigEndian.Uint16(frame[4:6]); v != walVersion {
		return walRecord{}, fmt.Errorf("record version %d, want %d", v, walVersion)
	}
	flags := binary.BigEndian.Uint16(frame[6:8])
	if flags != walFlagBatch {
		return walRecord{}, fmt.Errorf("record flags %#04x, want %#04x", flags, walFlagBatch)
	}
	payloadLen := int(binary.BigEndian.Uint32(frame[8:12]))
	if payloadLen < minWALPayload || payloadLen > maxWALPayload {
		return walRecord{}, fmt.Errorf("record payload length %d, want %d..%d",
			payloadLen, minWALPayload, maxWALPayload)
	}
	total := walHeaderLen + payloadLen + walCRCLen
	if len(frame) != total {
		return walRecord{}, fmt.Errorf("record is %d bytes, header describes %d", len(frame), total)
	}
	want := binary.BigEndian.Uint32(frame[total-walCRCLen:])
	got := crc32.ChecksumIEEE(frame[:total-walCRCLen])
	if got != want {
		return walRecord{}, fmt.Errorf("record crc32 %08x, want %08x", got, want)
	}

	seq, applied, batch, err := decodeWALPayload(frame[walHeaderLen:total-walCRCLen], lim)
	if err != nil {
		return walRecord{}, err
	}
	return walRecord{
		BatchSeq:     seq,
		AppliedIndex: applied,
		Batch:        batch,
		Size:         total,
	}, nil
}

func decodeWALPayload(payload []byte, lim limits) (uint64, uint64, Batch, error) {
	if len(payload) < minWALPayload {
		return 0, 0, Batch{}, fmt.Errorf("payload is %d bytes, want at least %d", len(payload), minWALPayload)
	}
	c := walCursor{b: payload}
	seq, err := c.u64()
	if err != nil {
		return 0, 0, Batch{}, err
	}
	if seq == 0 {
		return 0, 0, Batch{}, fmt.Errorf("batch sequence is zero")
	}
	applied, err := c.u64()
	if err != nil {
		return 0, 0, Batch{}, err
	}
	opCount, err := c.u32()
	if err != nil {
		return 0, 0, Batch{}, err
	}
	if opCount < 1 || int(opCount) > lim.maxBatchOps {
		return 0, 0, Batch{}, fmt.Errorf("payload has %d ops, want 1..%d", opCount, lim.maxBatchOps)
	}

	ops, err := decodeWireOps(&c, opCount, lim)
	if err != nil {
		return 0, 0, Batch{}, err
	}
	if c.remaining() != 0 {
		return 0, 0, Batch{}, fmt.Errorf("payload has %d trailing bytes", c.remaining())
	}
	return seq, applied, Batch{AppliedIndex: applied, Ops: ops}, nil
}

// decodeWireOps decodes opCount ops using the shared WAL/client encoding.
func decodeWireOps(c *walCursor, opCount uint32, lim limits) ([]Op, error) {
	ops := make([]Op, 0, opCount)
	for i := uint32(0); i < opCount; i++ {
		kindByte, err := c.u8()
		if err != nil {
			return nil, err
		}
		kind := OpKind(kindByte)
		if kind != OpPut && kind != OpDelete {
			return nil, fmt.Errorf("op %d has unknown kind %d", i, kindByte)
		}
		keyLen, err := c.u32()
		if err != nil {
			return nil, err
		}
		if keyLen < 1 || int(keyLen) > lim.maxKeyBytes {
			return nil, fmt.Errorf("op %d key length %d, want 1..%d", i, keyLen, lim.maxKeyBytes)
		}
		key, err := c.take(int(keyLen))
		if err != nil {
			return nil, err
		}
		op := Op{Kind: kind, Key: cloneValue(key)}
		if kind == OpPut {
			valLen, err := c.u32()
			if err != nil {
				return nil, err
			}
			if int(valLen) > lim.maxValueBytes {
				return nil, fmt.Errorf("op %d value length %d exceeds %d", i, valLen, lim.maxValueBytes)
			}
			value, err := c.take(int(valLen))
			if err != nil {
				return nil, err
			}
			// A zero-length put value is a live value and must not become a
			// tombstone (nil) when it crosses the codec.
			op.Value = make([]byte, len(value))
			copy(op.Value, value)
		}
		ops = append(ops, op)
	}
	return ops, nil
}

// appendWireOp appends the canonical op encoding used by both WAL records and
// client write requests. Delete ops carry no value field.
func appendWireOp(dst []byte, op Op) []byte {
	dst = append(dst, byte(op.Kind))
	dst = appendU32(dst, uint32(len(op.Key)))
	dst = append(dst, op.Key...)
	if op.Kind == OpPut {
		dst = appendU32(dst, uint32(len(op.Value)))
		dst = append(dst, op.Value...)
	}
	return dst
}

// scanWAL scans records in file order and stops at the first invalid record.
// prevSeq and prevApplied carry the replay state from earlier segments so a
// cross-segment regression is diagnosed as hard corruption.
func scanWAL(data []byte, prevSeq, prevApplied uint64, lim limits) walScan {
	s := walScan{LastSeq: prevSeq, MaxApplied: prevApplied}
	off := 0
	for off < len(data) {
		remaining := len(data) - off
		if remaining < walHeaderLen+walCRCLen {
			s.Invalid = true
			s.Reason = "unexpected EOF"
			break
		}
		if string(data[off:off+4]) != walMagic {
			s.Invalid = true
			s.Reason = "bad magic"
			break
		}
		if v := binary.BigEndian.Uint16(data[off+4 : off+6]); v != walVersion {
			s.Invalid = true
			s.Reason = fmt.Sprintf("unsupported version %d", v)
			break
		}
		flags := binary.BigEndian.Uint16(data[off+6 : off+8])
		if flags != walFlagBatch {
			s.Invalid = true
			s.Reason = fmt.Sprintf("bad flags %#04x", flags)
			break
		}
		payloadLen := int(binary.BigEndian.Uint32(data[off+8 : off+12]))
		if payloadLen < minWALPayload || payloadLen > maxWALPayload {
			s.Invalid = true
			s.Reason = fmt.Sprintf("bad length %d", payloadLen)
			break
		}
		total := walHeaderLen + payloadLen + walCRCLen
		if total > remaining {
			s.Invalid = true
			s.Reason = "unexpected EOF"
			break
		}
		rec, err := decodeWALRecord(data[off:off+total], lim)
		if err != nil {
			s.Invalid = true
			s.Reason = err.Error()
			break
		}
		if rec.BatchSeq <= s.LastSeq {
			s.Invalid = true
			s.Hard = true
			s.Reason = fmt.Sprintf("batch sequence %d after %d", rec.BatchSeq, s.LastSeq)
			break
		}
		if rec.AppliedIndex != 0 && rec.AppliedIndex <= s.MaxApplied {
			s.Invalid = true
			s.Hard = true
			s.Reason = fmt.Sprintf("applied index %d after %d", rec.AppliedIndex, s.MaxApplied)
			break
		}
		s.Records = append(s.Records, rec)
		s.LastSeq = rec.BatchSeq
		if rec.AppliedIndex > s.MaxApplied {
			s.MaxApplied = rec.AppliedIndex
		}
		off += total
	}
	s.ValidEnd = off
	return s
}

func walSegmentName(id uint64) string {
	return fmt.Sprintf("%s%06d%s", walPrefix, id, walSuffix)
}

// parseWALSegmentName returns (id, matched, err). A name with the wal- prefix
// and .log suffix but a non-canonical numeric ID is malformed. Unrelated names
// are not matched.
func parseWALSegmentName(name string) (uint64, bool, error) {
	return parseNumberedName(name, walPrefix, walSuffix, "WAL segment")
}

func parseSSTableName(name string) (uint64, bool, error) {
	return parseNumberedName(name, sstPrefix, sstSuffix, "SSTable")
}

func parseNumberedName(name, prefix, suffix, what string) (uint64, bool, error) {
	if !strings.HasPrefix(name, prefix) {
		return 0, false, nil
	}
	if !strings.HasSuffix(name, suffix) {
		return 0, true, fmt.Errorf("%s name %q does not end with %q", what, name, suffix)
	}
	if len(name) <= len(prefix)+len(suffix) {
		return 0, true, fmt.Errorf("%s name %q has no ID", what, name)
	}
	mid := name[len(prefix) : len(name)-len(suffix)]
	id, err := strconv.ParseUint(mid, 10, 64)
	if err != nil {
		return 0, true, fmt.Errorf("%s name %q has invalid ID: %v", what, name, err)
	}
	if id == 0 {
		return 0, true, fmt.Errorf("%s name %q has zero ID", what, name)
	}
	if fmt.Sprintf("%06d", id) != mid {
		return 0, true, fmt.Errorf("%s name %q is not canonical", what, name)
	}
	return id, true, nil
}

func appendU16(b []byte, v uint16) []byte {
	var tmp [2]byte
	binary.BigEndian.PutUint16(tmp[:], v)
	return append(b, tmp[:]...)
}

func appendU32(b []byte, v uint32) []byte {
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], v)
	return append(b, tmp[:]...)
}

func appendU64(b []byte, v uint64) []byte {
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], v)
	return append(b, tmp[:]...)
}

type walCursor struct {
	b   []byte
	off int
}

func (c *walCursor) remaining() int { return len(c.b) - c.off }

func (c *walCursor) take(n int) ([]byte, error) {
	if n < 0 || c.off+n > len(c.b) {
		return nil, fmt.Errorf("payload truncated at offset %d (want %d bytes, have %d)",
			c.off, n, c.remaining())
	}
	out := c.b[c.off : c.off+n]
	c.off += n
	return out, nil
}

func (c *walCursor) u8() (uint8, error) {
	b, err := c.take(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (c *walCursor) u32() (uint32, error) {
	b, err := c.take(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

func (c *walCursor) u64() (uint64, error) {
	b, err := c.take(8)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(b), nil
}
