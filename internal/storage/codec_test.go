package storage

import (
	"bytes"
	"strings"
	"testing"
)

func TestClientCodecRoundTrip(t *testing.T) {
	get := Request{Kind: RequestGet, RequestID: 11, Key: []byte("alpha")}
	payload, err := EncodeRequest(get)
	if err != nil {
		t.Fatalf("EncodeRequest(get): %v", err)
	}
	got, err := DecodeRequest(payload)
	if err != nil {
		t.Fatalf("DecodeRequest(get): %v", err)
	}
	if got.Kind != RequestGet || got.RequestID != 11 || !bytes.Equal(got.Key, []byte("alpha")) {
		t.Fatalf("decoded get = %+v", got)
	}

	write := Request{
		Kind:         RequestWrite,
		RequestID:    12,
		AppliedIndex: 9,
		Ops: []Op{
			putOp("a", "1"),
			{Kind: OpPut, Key: []byte("empty"), Value: []byte{}},
			deleteOp("b"),
		},
	}
	payload, err = EncodeRequest(write)
	if err != nil {
		t.Fatalf("EncodeRequest(write): %v", err)
	}
	got, err = DecodeRequest(payload)
	if err != nil {
		t.Fatalf("DecodeRequest(write): %v", err)
	}
	if got.Kind != RequestWrite || got.RequestID != 12 || got.AppliedIndex != 9 || len(got.Ops) != 3 {
		t.Fatalf("decoded write = %+v", got)
	}
	if got.Ops[1].Value == nil || len(got.Ops[1].Value) != 0 {
		t.Fatalf("empty put value = %#v, want non-nil empty", got.Ops[1].Value)
	}

	responses := []Response{
		{Kind: ResponseGet, RequestID: 12, Found: true, BatchSeq: 3, AppliedIndex: 9, Value: []byte("one")},
		{Kind: ResponseGet, RequestID: 13, AppliedIndex: 9},
		{Kind: ResponseGet, RequestID: 14, Found: true, BatchSeq: 4, AppliedIndex: 9, Value: []byte{}},
		{Kind: ResponseWrite, RequestID: 15, BatchSeq: 5, AppliedIndex: 10},
		{Kind: ResponseError, RequestID: 16, AppliedIndex: 10, Err: "bad batch"},
	}
	for _, resp := range responses {
		payload, err := EncodeResponse(resp)
		if err != nil {
			t.Fatalf("EncodeResponse(%+v): %v", resp, err)
		}
		got, err := DecodeResponse(payload)
		if err != nil {
			t.Fatalf("DecodeResponse(%+v): %v", resp, err)
		}
		if got.Kind != resp.Kind || got.RequestID != resp.RequestID ||
			got.Found != resp.Found || got.BatchSeq != resp.BatchSeq ||
			got.AppliedIndex != resp.AppliedIndex || got.Err != resp.Err ||
			!bytes.Equal(got.Value, resp.Value) {
			t.Fatalf("decoded response = %+v, want %+v", got, resp)
		}
		if resp.Found && got.Value == nil {
			t.Fatalf("found response lost its non-nil value: %+v", got)
		}
	}
}

func TestClientCodecRejectsBadCRC(t *testing.T) {
	payload, err := EncodeRequest(Request{Kind: RequestGet, RequestID: 1, Key: []byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	payload[10] ^= 0xff
	if _, err := DecodeRequest(payload); err == nil || !strings.Contains(err.Error(), "crc32") {
		t.Fatalf("DecodeRequest error = %v, want crc32 failure", err)
	}
}

func TestClientCodecRejectsBadHeader(t *testing.T) {
	base, err := EncodeRequest(Request{Kind: RequestGet, RequestID: 1, Key: []byte("a")})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name string
		edit func([]byte)
		want string
	}{
		{"magic", func(b []byte) { b[0] = 'X' }, "magic"},
		{"version", func(b []byte) { b[4] = 9 }, "version"},
		{"kind", func(b []byte) { b[6] = 9 }, "unknown"},
		{"flags", func(b []byte) { b[7] = 1 }, "flags"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload := cloneValue(base)
			tc.edit(payload)
			payload = resignFrame(payload)
			_, err := DecodeRequest(payload)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("DecodeRequest error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestClientCodecTruncatedNeverPanics(t *testing.T) {
	requests := []Request{
		{Kind: RequestGet, RequestID: 1, Key: []byte("a")},
		{Kind: RequestWrite, RequestID: 2, AppliedIndex: 3, Ops: []Op{putOp("a", "1"), deleteOp("b")}},
	}
	for _, req := range requests {
		payload, err := EncodeRequest(req)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < len(payload); i++ {
			if _, err := DecodeRequest(payload[:i]); err == nil {
				t.Fatalf("DecodeRequest accepted a %d-byte prefix", i)
			}
		}
	}

	responses := []Response{
		{Kind: ResponseGet, RequestID: 1, Found: true, BatchSeq: 1, Value: []byte("v")},
		{Kind: ResponseError, RequestID: 2, Err: "bad"},
	}
	for _, resp := range responses {
		payload, err := EncodeResponse(resp)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < len(payload); i++ {
			if _, err := DecodeResponse(payload[:i]); err == nil {
				t.Fatalf("DecodeResponse accepted a %d-byte prefix", i)
			}
		}
	}
}

func TestClientEncodeRejectsInvalidRequests(t *testing.T) {
	cases := []Request{
		{Kind: RequestKind(9), RequestID: 1},
		{Kind: RequestGet, RequestID: 1},
		{Kind: RequestWrite, RequestID: 1},
		{Kind: RequestWrite, RequestID: 1, Ops: []Op{{Kind: OpDelete, Key: []byte("a"), Value: []byte("v")}}},
		{Kind: RequestWrite, RequestID: 1, Ops: []Op{{Kind: OpPut, Key: make([]byte, globalMaxKeyBytes+1)}}},
	}
	for _, req := range cases {
		if _, err := EncodeRequest(req); err == nil {
			t.Fatalf("EncodeRequest accepted %+v", req)
		}
	}
}

func TestClientEncodeRejectsInvalidResponses(t *testing.T) {
	cases := []Response{
		{Kind: ResponseKind(9)},
		{Kind: ResponseError},
		{Kind: ResponseError, Found: true, Err: "x"},
		{Kind: ResponseError, Value: []byte("v"), Err: "x"},
		{Kind: ResponseGet, Err: "x"},
		{Kind: ResponseGet, Value: []byte("v")},
	}
	for _, resp := range cases {
		if _, err := EncodeResponse(resp); err == nil {
			t.Fatalf("EncodeResponse accepted %+v", resp)
		}
	}
}

func TestClientDecodeRejectsNotFoundWithValue(t *testing.T) {
	payload, err := EncodeResponse(Response{
		Kind: ResponseGet, RequestID: 1, Found: true, BatchSeq: 1, Value: []byte("v"),
	})
	if err != nil {
		t.Fatal(err)
	}
	payload[16] = 0 // found byte
	payload = resignFrame(payload)
	if _, err := DecodeResponse(payload); err == nil ||
		!strings.Contains(err.Error(), "not found") {
		t.Fatalf("DecodeResponse error = %v, want found/value mismatch", err)
	}
}

func TestClientDecodeRejectsUnknownKind(t *testing.T) {
	payload, err := EncodeResponse(Response{Kind: ResponseGet, RequestID: 1})
	if err != nil {
		t.Fatal(err)
	}
	payload[6] = 9
	payload = resignFrame(payload)
	if _, err := DecodeResponse(payload); err == nil ||
		!strings.Contains(err.Error(), "unknown") {
		t.Fatalf("DecodeResponse error = %v, want unknown kind", err)
	}
}
