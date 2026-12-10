package kv

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"

	"raftkv/internal/sim"
)

const (
	requestMagic  = "K4RQ"
	responseMagic = "K4RS"
)

// EncodeRequest produces the canonical CRC32-framed command payload. The
// resulting bytes are exactly what KV places in raft.ClientRequest.Data.
func EncodeRequest(req Request) ([]byte, error) {
	if err := ValidateRequest(req); err != nil {
		return nil, err
	}
	b := make([]byte, 0, 64+len(req.Key)+len(req.Ops)*8)
	b = append(b, requestMagic...)
	b = appendU16(b, KVFormatVersion)
	b = append(b, byte(req.Kind))
	b = appendU16(b, uint16(req.ClientID))
	b = appendU64(b, req.Seq)
	switch req.Kind {
	case RequestGet:
		b = appendU16(b, uint16(len(req.Key)))
		b = append(b, req.Key...)
	case RequestBatch:
		b = appendU16(b, uint16(len(req.Conditions)))
		for _, cond := range req.Conditions {
			if cond.Found {
				b = append(b, 1)
			} else {
				b = append(b, 0)
			}
			b = appendU16(b, uint16(len(cond.Key)))
			b = append(b, cond.Key...)
			if cond.Found {
				b = appendU16(b, uint16(len(cond.Value)))
				b = append(b, cond.Value...)
			}
		}
		b = appendU16(b, uint16(len(req.Ops)))
		for _, op := range req.Ops {
			b = append(b, byte(op.Kind))
			b = appendU16(b, uint16(len(op.Key)))
			b = append(b, op.Key...)
			if op.Kind == OpPut {
				b = appendU16(b, uint16(len(op.Value)))
				b = append(b, op.Value...)
			}
		}
	default:
		return nil, fmt.Errorf("request kind %d is unknown", req.Kind)
	}
	if len(b)+4 > MaxCommandBytes {
		return nil, fmt.Errorf("encoded command is %d bytes, cap %d", len(b)+4, MaxCommandBytes)
	}
	b = appendU32(b, crc32.ChecksumIEEE(b))
	return b, nil
}

// DecodeRequest parses a command payload. Malformed input returns an error and
// never panics.
func DecodeRequest(payload []byte) (Request, error) {
	if len(payload) < 21 {
		return Request{}, fmt.Errorf("command is %d bytes, want at least 21", len(payload))
	}
	if len(payload) > MaxCommandBytes {
		return Request{}, fmt.Errorf("command is %d bytes, cap %d", len(payload), MaxCommandBytes)
	}
	if err := checkCRC(payload, "command"); err != nil {
		return Request{}, err
	}
	r := &wireReader{b: payload[:len(payload)-4]}
	if magic, err := r.raw(4); err != nil || string(magic) != requestMagic {
		if err != nil {
			return Request{}, err
		}
		return Request{}, fmt.Errorf("command has bad magic %q", string(magic))
	}
	version := r.u16()
	if version != KVFormatVersion {
		return Request{}, fmt.Errorf("command version %d, want %d", version, KVFormatVersion)
	}
	req := Request{
		Kind:     RequestKind(r.u8()),
		ClientID: sim.NodeID(r.u16()),
		Seq:      r.u64(),
	}
	switch req.Kind {
	case RequestGet:
		n := int(r.u16())
		req.Key = cloneBytes(r.bytes(n))
	case RequestBatch:
		condCount := int(r.u16())
		if condCount > MaxConditions {
			return Request{}, fmt.Errorf("command has %d conditions, cap %d", condCount, MaxConditions)
		}
		req.Conditions = make([]Condition, condCount)
		for i := 0; i < condCount; i++ {
			found := r.u8()
			if found > 1 {
				return Request{}, fmt.Errorf("condition %d has found byte %d", i, found)
			}
			keyLen := int(r.u16())
			cond := Condition{Key: cloneBytes(r.bytes(keyLen)), Found: found == 1}
			if cond.Found {
				valueLen := int(r.u16())
				cond.Value = cloneBytes(r.bytes(valueLen))
			}
			req.Conditions[i] = cond
		}
		opCount := int(r.u16())
		if opCount > MaxBatchOps {
			return Request{}, fmt.Errorf("command has %d ops, cap %d", opCount, MaxBatchOps)
		}
		req.Ops = make([]Op, opCount)
		for i := 0; i < opCount; i++ {
			op := Op{Kind: OpKind(r.u8()), Key: cloneBytes(r.bytes(int(r.u16())))}
			if op.Kind == OpPut {
				op.Value = cloneBytes(r.bytes(int(r.u16())))
			}
			req.Ops[i] = op
		}
	default:
		return Request{}, fmt.Errorf("command kind %d is unknown", req.Kind)
	}
	if err := r.done(); err != nil {
		return Request{}, err
	}
	if err := ValidateRequest(req); err != nil {
		return Request{}, err
	}
	return req, nil
}

// EncodeResponse produces the canonical CRC32-framed response payload.
func EncodeResponse(resp Response) ([]byte, error) {
	if resp.Status < StatusOK || resp.Status > StatusError {
		return nil, fmt.Errorf("response status %d is unknown", resp.Status)
	}
	if len(resp.Err) > MaxErrorBytes {
		return nil, fmt.Errorf("response error is %d bytes, cap %d", len(resp.Err), MaxErrorBytes)
	}
	if len(resp.Value) > MaxValueBytes {
		return nil, fmt.Errorf("response value is %d bytes, cap %d", len(resp.Value), MaxValueBytes)
	}
	b := make([]byte, 0, 64+len(resp.Err)+len(resp.Value))
	b = append(b, responseMagic...)
	b = appendU16(b, KVFormatVersion)
	b = append(b, byte(resp.Kind))
	b = append(b, byte(resp.Status))
	b = appendU16(b, uint16(resp.ClientID))
	b = appendU64(b, resp.Seq)
	b = appendU64(b, resp.Term)
	b = appendU16(b, uint16(resp.LeaderID))
	b = appendU64(b, resp.AppliedIndex)
	if resp.Found {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = appendU32(b, uint32(len(resp.Err)))
	b = append(b, resp.Err...)
	b = appendU16(b, uint16(len(resp.Value)))
	b = append(b, resp.Value...)
	if len(b)+4 > maxResponseBytes {
		return nil, fmt.Errorf("encoded response is %d bytes, cap %d", len(b)+4, maxResponseBytes)
	}
	b = appendU32(b, crc32.ChecksumIEEE(b))
	return b, nil
}

// DecodeResponse parses a response payload and reports malformed input as an
// error.
func DecodeResponse(payload []byte) (Response, error) {
	if len(payload) < 47 {
		return Response{}, fmt.Errorf("response is %d bytes, want at least 47", len(payload))
	}
	if len(payload) > maxResponseBytes {
		return Response{}, fmt.Errorf("response is %d bytes, cap %d", len(payload), maxResponseBytes)
	}
	if err := checkCRC(payload, "response"); err != nil {
		return Response{}, err
	}
	r := &wireReader{b: payload[:len(payload)-4]}
	if magic, err := r.raw(4); err != nil || string(magic) != responseMagic {
		if err != nil {
			return Response{}, err
		}
		return Response{}, fmt.Errorf("response has bad magic %q", string(magic))
	}
	version := r.u16()
	if version != KVFormatVersion {
		return Response{}, fmt.Errorf("response version %d, want %d", version, KVFormatVersion)
	}
	resp := Response{
		Kind:         RequestKind(r.u8()),
		Status:       Status(r.u8()),
		ClientID:     sim.NodeID(r.u16()),
		Seq:          r.u64(),
		Term:         r.u64(),
		LeaderID:     sim.NodeID(r.u16()),
		AppliedIndex: r.u64(),
	}
	if resp.Status < StatusOK || resp.Status > StatusError {
		return Response{}, fmt.Errorf("response status %d is unknown", resp.Status)
	}
	found := r.u8()
	if found > 1 {
		return Response{}, fmt.Errorf("response found byte %d", found)
	}
	resp.Found = found == 1
	resp.Err = string(r.bytes(int(r.u32())))
	resp.Value = cloneBytes(r.bytes(int(r.u16())))
	if err := r.done(); err != nil {
		return Response{}, err
	}
	if len(resp.Err) > MaxErrorBytes {
		return Response{}, fmt.Errorf("response error is %d bytes, cap %d", len(resp.Err), MaxErrorBytes)
	}
	if len(resp.Value) > MaxValueBytes {
		return Response{}, fmt.Errorf("response value is %d bytes, cap %d", len(resp.Value), MaxValueBytes)
	}
	return resp, nil
}

func checkCRC(payload []byte, what string) error {
	if len(payload) < 4 {
		return fmt.Errorf("%s has no CRC", what)
	}
	want := binary.BigEndian.Uint32(payload[len(payload)-4:])
	got := crc32.ChecksumIEEE(payload[:len(payload)-4])
	if got != want {
		return fmt.Errorf("%s CRC %08x, want %08x", what, got, want)
	}
	return nil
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

// wireReader is a bounds-checked big-endian reader. Once an error occurs every
// later read returns a zero value and the final done() reports the first error.
type wireReader struct {
	b   []byte
	off int
	err error
}

func (r *wireReader) fail(format string, args ...any) {
	if r.err == nil {
		r.err = fmt.Errorf(format, args...)
	}
}

func (r *wireReader) raw(n int) ([]byte, error) {
	if r.err != nil {
		return nil, r.err
	}
	if n < 0 || r.off+n > len(r.b) {
		r.fail("truncated payload: need %d bytes at offset %d of %d", n, r.off, len(r.b))
		return nil, r.err
	}
	out := r.b[r.off : r.off+n]
	r.off += n
	return out, nil
}

func (r *wireReader) bytes(n int) []byte {
	b, err := r.raw(n)
	if err != nil {
		return nil
	}
	return b
}

func (r *wireReader) u8() uint8 {
	b := r.bytes(1)
	if len(b) != 1 {
		return 0
	}
	return b[0]
}

func (r *wireReader) u16() uint16 {
	b := r.bytes(2)
	if len(b) != 2 {
		return 0
	}
	return binary.BigEndian.Uint16(b)
}

func (r *wireReader) u32() uint32 {
	b := r.bytes(4)
	if len(b) != 4 {
		return 0
	}
	return binary.BigEndian.Uint32(b)
}

func (r *wireReader) u64() uint64 {
	b := r.bytes(8)
	if len(b) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}

func (r *wireReader) done() error {
	if r.err != nil {
		return r.err
	}
	if r.off != len(r.b) {
		return fmt.Errorf("payload has %d trailing bytes", len(r.b)-r.off)
	}
	return nil
}
