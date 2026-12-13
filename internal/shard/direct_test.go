package shard

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"reflect"
	"testing"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

type testCodec struct {
	size int
}

func (c testCodec) EncodeBalance(balance uint64) []byte {
	if c.size > 0 {
		return bytes.Repeat([]byte{0xaa}, c.size)
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], balance)
	return b[:]
}

func (c testCodec) DecodeBalance(value []byte) (uint64, bool) {
	if len(value) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(value), true
}

func TestPlanPutGetDelete(t *testing.T) {
	router, err := NewRouter(3)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte("acct/001")
	shard, err := router.Shard(key)
	if err != nil {
		t.Fatal(err)
	}

	putShard, put, err := PlanPut(router, key, []byte("value"))
	if err != nil {
		t.Fatalf("PlanPut: %v", err)
	}
	if putShard != shard {
		t.Fatalf("PlanPut shard = %d, want %d", putShard, shard)
	}
	if put.Kind != kv.RequestBatch || put.ClientID != 0 || put.Seq != 0 {
		t.Fatalf("PlanPut request = %+v", put)
	}
	if len(put.Conditions) != 0 || len(put.Ops) != 1 {
		t.Fatalf("PlanPut conditions/ops = %d/%d", len(put.Conditions), len(put.Ops))
	}
	if op := put.Ops[0]; op.Kind != kv.OpPut || !bytes.Equal(op.Key, key) || !bytes.Equal(op.Value, []byte("value")) {
		t.Fatalf("PlanPut op = %+v", op)
	}
	validateBuiltRequest(t, put)

	getShard, get, err := PlanGet(router, key)
	if err != nil {
		t.Fatalf("PlanGet: %v", err)
	}
	if getShard != shard || get.Kind != kv.RequestGet || !bytes.Equal(get.Key, key) {
		t.Fatalf("PlanGet = shard %d request %+v", getShard, get)
	}
	validateBuiltRequest(t, get)

	deleteShard, del, err := PlanDelete(router, key)
	if err != nil {
		t.Fatalf("PlanDelete: %v", err)
	}
	if deleteShard != shard || del.Kind != kv.RequestBatch || len(del.Ops) != 1 || del.Ops[0].Kind != kv.OpDelete {
		t.Fatalf("PlanDelete = shard %d request %+v", deleteShard, del)
	}
	validateBuiltRequest(t, del)

	note := []byte("note/2/hello")
	noteShard, _, err := PlanPut(router, note, nil)
	if err != nil {
		t.Fatalf("PlanPut(note): %v", err)
	}
	if noteShard != 2 {
		t.Fatalf("PlanPut(note) shard = %d, want 2", noteShard)
	}

	if _, _, err := PlanPut(router, []byte("txn/0/x"), []byte("v")); err == nil {
		t.Fatalf("PlanPut(protocol key) succeeded")
	}
	if _, _, err := PlanGet(router, []byte("ledger/0/x")); err == nil {
		t.Fatalf("PlanGet(protocol key) succeeded")
	}
	if _, _, err := PlanDelete(router, []byte("note/0/")); err == nil {
		t.Fatalf("PlanDelete(malformed note) succeeded")
	}
	if _, _, err := PlanPut(router, key, make([]byte, kv.MaxValueBytes+1)); err == nil {
		t.Fatalf("PlanPut(oversized value) succeeded")
	}
	if _, _, err := PlanPut(router, key, make([]byte, kv.MaxValueBytes)); err != nil {
		t.Fatalf("PlanPut(max value): %v", err)
	}
}

func TestPlanTransferSameShard(t *testing.T) {
	router, err := NewRouter(3)
	if err != nil {
		t.Fatal(err)
	}
	from, to, shard := sameShardAccounts(t, router)
	ledger := ledgerKey(shard, 21, 1)
	value := bytes.Repeat([]byte{0x42}, 30)
	codec := testCodec{}

	gotShard, req, ok, err := PlanTransfer(router, codec, []byte(from), []byte(to), 900, 1100, 100, ledger, value)
	if err != nil {
		t.Fatalf("PlanTransfer: %v", err)
	}
	if !ok || gotShard != shard {
		t.Fatalf("PlanTransfer = shard %d ok %v, want %d true", gotShard, ok, shard)
	}
	if req.Kind != kv.RequestBatch || req.ClientID != 0 || req.Seq != 0 {
		t.Fatalf("PlanTransfer request = %+v", req)
	}
	wantConditions := []kv.Condition{
		{Key: []byte(from), Found: true, Value: codec.EncodeBalance(900)},
		{Key: []byte(to), Found: true, Value: codec.EncodeBalance(1100)},
		{Key: ledger, Found: false},
	}
	if !reflect.DeepEqual(req.Conditions, wantConditions) {
		t.Fatalf("conditions = %+v, want %+v", req.Conditions, wantConditions)
	}
	wantOps := []kv.Op{
		{Kind: kv.OpPut, Key: []byte(from), Value: codec.EncodeBalance(800)},
		{Kind: kv.OpPut, Key: []byte(to), Value: codec.EncodeBalance(1200)},
		{Kind: kv.OpPut, Key: ledger, Value: value},
	}
	if !reflect.DeepEqual(req.Ops, wantOps) {
		t.Fatalf("ops = %+v, want %+v", req.Ops, wantOps)
	}
	validateBuiltRequest(t, req)

	// Exactly MaxUint64 is the largest representable destination balance.
	_, _, ok, err = PlanTransfer(router, codec, []byte(from), []byte(to),
		1000, math.MaxUint64-1, 1, ledger, value)
	if err != nil || !ok {
		t.Fatalf("PlanTransfer(MaxUint64 edge) = ok %v err %v", ok, err)
	}
}

func TestPlanTransferCrossShard(t *testing.T) {
	router, err := NewRouter(3)
	if err != nil {
		t.Fatal(err)
	}
	from, to, fromShard := crossShardAccounts(t, router)
	gotShard, req, ok, err := PlanTransfer(router, nil, []byte(from), []byte(to), 1000, 1000, 1, nil, nil)
	if err != nil {
		t.Fatalf("PlanTransfer(cross-shard): %v", err)
	}
	if ok {
		t.Fatalf("PlanTransfer(cross-shard) ok = true")
	}
	if gotShard != fromShard {
		t.Fatalf("PlanTransfer(cross-shard) shard = %d, want from shard %d", gotShard, fromShard)
	}
	if !reflect.DeepEqual(req, kv.Request{}) {
		t.Fatalf("PlanTransfer(cross-shard) request = %+v, want zero", req)
	}
}

func TestPlanTransferValidation(t *testing.T) {
	router, err := NewRouter(3)
	if err != nil {
		t.Fatal(err)
	}
	from, to, shard := sameShardAccounts(t, router)
	fromKey, toKey := []byte(from), []byte(to)
	ledger := ledgerKey(shard, 21, 1)
	codec := testCodec{}
	wrongLedger := ledgerKey((shard+1)%3, 21, 1)

	tests := []struct {
		name      string
		codec     ValueCodec
		from, to  []byte
		fromBal   uint64
		toBal     uint64
		amount    uint64
		ledger    []byte
		ledgerVal []byte
	}{
		{"equal accounts", codec, fromKey, fromKey, 1000, 1000, 1, ledger, []byte("l")},
		{"zero amount", codec, fromKey, toKey, 1000, 1000, 0, ledger, []byte("l")},
		{"insufficient from", codec, fromKey, toKey, 10, 1000, 11, ledger, []byte("l")},
		{"to overflow", codec, fromKey, toKey, 1000, math.MaxUint64, 1, ledger, []byte("l")},
		{"invalid from", codec, []byte("txn/0/x"), toKey, 1000, 1000, 1, ledger, []byte("l")},
		{"invalid to", codec, fromKey, []byte("ledger/0/x"), 1000, 1000, 1, ledger, []byte("l")},
		{"nil ledger", codec, fromKey, toKey, 1000, 1000, 1, nil, []byte("l")},
		{"normal ledger key", codec, fromKey, toKey, 1000, 1000, 1, []byte("ledgerish"), []byte("l")},
		{"txn ledger key", codec, fromKey, toKey, 1000, 1000, 1, []byte("txn/0/x"), []byte("l")},
		{"malformed ledger key", codec, fromKey, toKey, 1000, 1000, 1, []byte("ledger/0/"), []byte("l")},
		{"wrong shard ledger key", codec, fromKey, toKey, 1000, 1000, 1, wrongLedger, []byte("l")},
		{"empty ledger value", codec, fromKey, toKey, 1000, 1000, 1, ledger, nil},
		{"oversized ledger value", codec, fromKey, toKey, 1000, 1000, 1, ledger, make([]byte, kv.MaxValueBytes+1)},
		{"nil codec", nil, fromKey, toKey, 1000, 1000, 1, ledger, []byte("l")},
		{"oversized encoded balance", testCodec{size: kv.MaxValueBytes + 1}, fromKey, toKey, 1000, 1000, 1, ledger, []byte("l")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, _, err := PlanTransfer(router, tt.codec, tt.from, tt.to, tt.fromBal, tt.toBal, tt.amount, tt.ledger, tt.ledgerVal)
			if err == nil {
				t.Fatalf("PlanTransfer succeeded, want error")
			}
		})
	}
}

func TestPlanTransferNilRouter(t *testing.T) {
	if _, _, _, err := PlanTransfer(nil, testCodec{}, []byte("a"), []byte("b"), 1, 1, 1, []byte("ledger/0/x"), []byte("l")); err == nil {
		t.Fatalf("PlanTransfer(nil router) succeeded")
	}
}

func validateBuiltRequest(t *testing.T, req kv.Request) {
	t.Helper()
	req.ClientID = sim.NodeID(21)
	req.Seq = 1
	if err := kv.ValidateRequest(req); err != nil {
		t.Fatalf("built request is invalid: %v", err)
	}
}

func sameShardAccounts(t *testing.T, router *Router) (string, string, ShardID) {
	t.Helper()
	byShard := make([][]string, router.ShardCount())
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("acct/%03d", i)
		id, err := router.Shard([]byte(key))
		if err != nil {
			t.Fatal(err)
		}
		byShard[int(id)] = append(byShard[int(id)], key)
	}
	for id, keys := range byShard {
		if len(keys) >= 2 {
			return keys[0], keys[1], ShardID(id)
		}
	}
	t.Fatalf("no same-shard account pair")
	return "", "", 0
}

func crossShardAccounts(t *testing.T, router *Router) (string, string, ShardID) {
	t.Helper()
	var keys []string
	var shards []ShardID
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("acct/%03d", i)
		id, err := router.Shard([]byte(key))
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, key)
		shards = append(shards, id)
	}
	for i := range keys {
		for j := range keys {
			if shards[i] != shards[j] {
				return keys[i], keys[j], shards[i]
			}
		}
	}
	t.Fatalf("no cross-shard account pair")
	return "", "", 0
}

func ledgerKey(shard ShardID, client sim.NodeID, transfer uint64) []byte {
	return []byte(fmt.Sprintf("ledger/%d/%04d/%020d", shard, client, transfer))
}
