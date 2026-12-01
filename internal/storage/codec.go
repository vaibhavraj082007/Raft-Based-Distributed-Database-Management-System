package storage

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

const (
	requestMagic  = "S3RQ"
	responseMagic = "S3RS"
	wireVersion   = FormatVersion
	maxErrorBytes = 4096
)

// RequestKind identifies a client request.
type RequestKind uint8

const (
	RequestGet   RequestKind = 1
	RequestWrite RequestKind = 2
)

// ResponseKind identifies a client response.
type ResponseKind uint8

const (
	ResponseGet   ResponseKind = 1
	ResponseWrite ResponseKind = 2
	ResponseError ResponseKind = 3
)

// Request is the Stage 3 test/scenario API. The storage engine never uses the
// client codec for durability.
type Request struct {
	Kind         RequestKind
	RequestID    uint64
	Key          []byte
	AppliedIndex uint64
	Ops          []Op
}

// Response is the deterministic reply to a Request.
type Response struct {
	Kind         ResponseKind
	RequestID    uint64
	Found        bool
	BatchSeq     uint64
	AppliedIndex uint64
	Value        []byte
	Err          string
}

// EncodeRequest produces the canonical "S3RQ" request payload.
func EncodeRequest(req Request) ([]byte, error) {
	b := make([]byte, 0, 32+len(req.Key)+len(req.Ops)*8)
	b = append(b, requestMagic...)
	b = appendU16(b, wireVersion)
	b = append(b, byte(req.Kind))
	b = append(b, 0)
	b = appendU64(b, req.RequestID)
	switch req.Kind {
	case RequestGet:
		if len(req.Key) < 1 || len(req.Key) > globalMaxKeyBytes {
			return nil, fmt.Errorf("get key length %d, want 1..%d", len(req.Key), globalMaxKeyBytes)
		}
		b = appendU32(b, uint32(len(req.Key)))
		b = append(b, req.Key...)
	case RequestWrite:
		batch := Batch{AppliedIndex: req.AppliedIndex, Ops: req.Ops}
		if err := validateBatch(batch, defaultLimits()); err != nil {
			return nil, err
		}
		b = appendU64(b, req.AppliedIndex)
		b = appendU32(b, uint32(len(req.Ops)))
		for _, op := range req.Ops {
			b = appendWireOp(b, op)
		}
	default:
		return nil, fmt.Errorf("request kind %d is unknown", req.Kind)
	}
	b = appendU32(b, crc32.ChecksumIEEE(b))
	return b, nil
}

// DecodeRequest parses and validates an "S3RQ" payload. Malformed requests
// return an error; they must never panic the storage node.
func DecodeRequest(payload []byte) (Request, error) {
	if len(payload) < 16 {
		return Request{}, fmt.Errorf("request is %d bytes, want at least 16", len(payload))
	}
	if err := checkWireCRC(payload, "request"); err != nil {
		return Request{}, err
	}
	c := walCursor{b: payload[:len(payload)-4]}
	magic, err := c.take(4)
	if err != nil {
		return Request{}, err
	}
	if string(magic) != requestMagic {
		return Request{}, fmt.Errorf("request has bad magic %q", string(magic))
	}
	version, err := c.u16()
	if err != nil {
		return Request{}, err
	}
	if version != wireVersion {
		return Request{}, fmt.Errorf("request version %d, want %d", version, wireVersion)
	}
	kindByte, err := c.u8()
	if err != nil {
		return Request{}, err
	}
	flags, err := c.u8()
	if err != nil {
		return Request{}, err
	}
	if flags != 0 {
		return Request{}, fmt.Errorf("request flags %#02x, want 0", flags)
	}
	requestID, err := c.u64()
	if err != nil {
		return Request{}, err
	}
	req := Request{Kind: RequestKind(kindByte), RequestID: requestID}
	switch req.Kind {
	case RequestGet:
		keyLen, err := c.u32()
		if err != nil {
			return Request{}, err
		}
		if keyLen < 1 || int(keyLen) > globalMaxKeyBytes {
			return Request{}, fmt.Errorf("get key length %d, want 1..%d", keyLen, globalMaxKeyBytes)
		}
		key, err := c.take(int(keyLen))
		if err != nil {
			return Request{}, err
		}
		req.Key = cloneValue(key)
	case RequestWrite:
		applied, err := c.u64()
		if err != nil {
			return Request{}, err
		}
		opCount, err := c.u32()
		if err != nil {
			return Request{}, err
		}
		if opCount < 1 || int(opCount) > globalMaxBatchOps {
			return Request{}, fmt.Errorf("write has %d ops, want 1..%d", opCount, globalMaxBatchOps)
		}
		ops, err := decodeWireOps(&c, opCount, defaultLimits())
		if err != nil {
			return Request{}, err
		}
		req.AppliedIndex = applied
		req.Ops = ops
	default:
		return Request{}, fmt.Errorf("request kind %d is unknown", req.Kind)
	}
	if c.remaining() != 0 {
		return Request{}, fmt.Errorf("request has %d trailing bytes", c.remaining())
	}
	return req, nil
}

// EncodeResponse produces the canonical "S3RS" response payload.
func EncodeResponse(resp Response) ([]byte, error) {
	if resp.Kind != ResponseGet && resp.Kind != ResponseWrite && resp.Kind != ResponseError {
		return nil, fmt.Errorf("response kind %d is unknown", resp.Kind)
	}
	if resp.Kind == ResponseError {
		if resp.Err == "" {
			return nil, fmt.Errorf("error response has empty error text")
		}
		if resp.Found || len(resp.Value) != 0 {
			return nil, fmt.Errorf("error response carries a value")
		}
	} else if resp.Err != "" {
		return nil, fmt.Errorf("successful response carries error text %q", resp.Err)
	}
	if !resp.Found && len(resp.Value) != 0 {
		return nil, fmt.Errorf("response is not found but carries %d value bytes", len(resp.Value))
	}
	if len(resp.Value) > globalMaxValueBytes {
		return nil, fmt.Errorf("response value length %d exceeds %d", len(resp.Value), globalMaxValueBytes)
	}
	if len(resp.Err) > maxErrorBytes {
		return nil, fmt.Errorf("response error length %d exceeds %d", len(resp.Err), maxErrorBytes)
	}

	b := make([]byte, 0, 45+len(resp.Value)+len(resp.Err))
	b = append(b, responseMagic...)
	b = appendU16(b, wireVersion)
	b = append(b, byte(resp.Kind))
	b = append(b, 0)
	b = appendU64(b, resp.RequestID)
	if resp.Found {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = appendU64(b, resp.BatchSeq)
	b = appendU64(b, resp.AppliedIndex)
	b = appendU32(b, uint32(len(resp.Value)))
	b = append(b, resp.Value...)
	b = appendU32(b, uint32(len(resp.Err)))
	b = append(b, resp.Err...)
	b = appendU32(b, crc32.ChecksumIEEE(b))
	return b, nil
}

// DecodeResponse parses and validates an "S3RS" payload.
func DecodeResponse(payload []byte) (Response, error) {
	if len(payload) < 45 {
		return Response{}, fmt.Errorf("response is %d bytes, want at least 45", len(payload))
	}
	if err := checkWireCRC(payload, "response"); err != nil {
		return Response{}, err
	}
	c := walCursor{b: payload[:len(payload)-4]}
	magic, err := c.take(4)
	if err != nil {
		return Response{}, err
	}
	if string(magic) != responseMagic {
		return Response{}, fmt.Errorf("response has bad magic %q", string(magic))
	}
	version, err := c.u16()
	if err != nil {
		return Response{}, err
	}
	if version != wireVersion {
		return Response{}, fmt.Errorf("response version %d, want %d", version, wireVersion)
	}
	kindByte, err := c.u8()
	if err != nil {
		return Response{}, err
	}
	flags, err := c.u8()
	if err != nil {
		return Response{}, err
	}
	if flags != 0 {
		return Response{}, fmt.Errorf("response flags %#02x, want 0", flags)
	}
	requestID, err := c.u64()
	if err != nil {
		return Response{}, err
	}
	foundByte, err := c.u8()
	if err != nil {
		return Response{}, err
	}
	if foundByte > 1 {
		return Response{}, fmt.Errorf("response found %d, want 0 or 1", foundByte)
	}
	batchSeq, err := c.u64()
	if err != nil {
		return Response{}, err
	}
	applied, err := c.u64()
	if err != nil {
		return Response{}, err
	}
	valueLen, err := c.u32()
	if err != nil {
		return Response{}, err
	}
	if int(valueLen) > globalMaxValueBytes {
		return Response{}, fmt.Errorf("response value length %d exceeds %d", valueLen, globalMaxValueBytes)
	}
	value, err := c.take(int(valueLen))
	if err != nil {
		return Response{}, err
	}
	errLen, err := c.u32()
	if err != nil {
		return Response{}, err
	}
	if int(errLen) > maxErrorBytes {
		return Response{}, fmt.Errorf("response error length %d exceeds %d", errLen, maxErrorBytes)
	}
	errText, err := c.take(int(errLen))
	if err != nil {
		return Response{}, err
	}
	if c.remaining() != 0 {
		return Response{}, fmt.Errorf("response has %d trailing bytes", c.remaining())
	}

	resp := Response{
		Kind:         ResponseKind(kindByte),
		RequestID:    requestID,
		Found:        foundByte == 1,
		BatchSeq:     batchSeq,
		AppliedIndex: applied,
		Err:          string(errText),
	}
	if resp.Found {
		resp.Value = cloneValue(value)
	}
	switch resp.Kind {
	case ResponseGet, ResponseWrite:
		if resp.Err != "" {
			return Response{}, fmt.Errorf("successful response carries error text %q", resp.Err)
		}
	case ResponseError:
		if resp.Err == "" {
			return Response{}, fmt.Errorf("error response has empty error text")
		}
		if resp.Found || valueLen != 0 {
			return Response{}, fmt.Errorf("error response carries a value")
		}
	default:
		return Response{}, fmt.Errorf("response kind %d is unknown", resp.Kind)
	}
	if !resp.Found && valueLen != 0 {
		return Response{}, fmt.Errorf("response is not found but carries %d value bytes", valueLen)
	}
	return resp, nil
}

func checkWireCRC(payload []byte, what string) error {
	want := binary.BigEndian.Uint32(payload[len(payload)-4:])
	got := crc32.ChecksumIEEE(payload[:len(payload)-4])
	if got != want {
		return fmt.Errorf("%s crc32 %08x, want %08x", what, got, want)
	}
	return nil
}

func (c *walCursor) u16() (uint16, error) {
	b, err := c.take(2)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(b), nil
}
