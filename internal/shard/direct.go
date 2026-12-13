package shard

import (
	"bytes"
	"fmt"
	"math"

	"raftkv/internal/kv"
)

// ValueCodec is the scenario-owned account value encoding. Keeping it here
// lets internal/shard build CAS requests without importing internal/txn.
type ValueCodec interface {
	EncodeBalance(uint64) []byte
	DecodeBalance([]byte) (uint64, bool)
}

// PlanPut builds a one-op batch that writes an ordinary user key.
func PlanPut(r *Router, key, value []byte) (ShardID, kv.Request, error) {
	id, err := directShard(r, key)
	if err != nil {
		return 0, kv.Request{}, err
	}
	if len(value) > kv.MaxValueBytes {
		return 0, kv.Request{}, fmt.Errorf("shard: put value is %d bytes, cap %d", len(value), kv.MaxValueBytes)
	}
	return id, kv.Request{
		Kind: kv.RequestBatch,
		Ops:  []kv.Op{{Kind: kv.OpPut, Key: key, Value: value}},
	}, nil
}

// PlanGet builds a read for an ordinary user key.
func PlanGet(r *Router, key []byte) (ShardID, kv.Request, error) {
	id, err := directShard(r, key)
	if err != nil {
		return 0, kv.Request{}, err
	}
	return id, kv.Request{Kind: kv.RequestGet, Key: key}, nil
}

// PlanDelete builds a one-op batch that deletes an ordinary user key.
func PlanDelete(r *Router, key []byte) (ShardID, kv.Request, error) {
	id, err := directShard(r, key)
	if err != nil {
		return 0, kv.Request{}, err
	}
	return id, kv.Request{
		Kind: kv.RequestBatch,
		Ops:  []kv.Op{{Kind: kv.OpDelete, Key: key}},
	}, nil
}

// PlanTransfer builds an atomic same-shard transfer. It returns ok=false with
// the from shard (the future primary) when the accounts live on different
// shards; the caller then builds a transaction descriptor instead. The caller
// sets ClientID and Seq.
func PlanTransfer(r *Router, codec ValueCodec, from, to []byte,
	fromBalance, toBalance, amount uint64,
	ledgerKey, ledgerValue []byte,
) (ShardID, kv.Request, bool, error) {
	if r == nil {
		return 0, kv.Request{}, false, fmt.Errorf("shard: nil router")
	}
	if bytes.Equal(from, to) {
		return 0, kv.Request{}, false, fmt.Errorf("shard: transfer from and to keys are equal")
	}
	if amount == 0 {
		return 0, kv.Request{}, false, fmt.Errorf("shard: transfer amount must be non-zero")
	}
	if fromBalance < amount {
		return 0, kv.Request{}, false, fmt.Errorf("shard: transfer amount %d exceeds from balance %d", amount, fromBalance)
	}
	if toBalance > math.MaxUint64-amount {
		return 0, kv.Request{}, false, fmt.Errorf("shard: transfer would overflow to balance %d", toBalance)
	}
	fromShard, err := directShard(r, from)
	if err != nil {
		return 0, kv.Request{}, false, err
	}
	toShard, err := directShard(r, to)
	if err != nil {
		return 0, kv.Request{}, false, err
	}
	if fromShard != toShard {
		return fromShard, kv.Request{}, false, nil
	}
	if err := validateLedgerKey(r, ledgerKey, fromShard); err != nil {
		return 0, kv.Request{}, false, err
	}
	if len(ledgerValue) == 0 {
		return 0, kv.Request{}, false, fmt.Errorf("shard: transfer ledger value is empty")
	}
	if len(ledgerValue) > kv.MaxValueBytes {
		return 0, kv.Request{}, false, fmt.Errorf("shard: transfer ledger value is %d bytes, cap %d", len(ledgerValue), kv.MaxValueBytes)
	}
	if codec == nil {
		return 0, kv.Request{}, false, fmt.Errorf("shard: transfer balance codec is nil")
	}
	fromBefore, err := encodeBalance(codec, fromBalance)
	if err != nil {
		return 0, kv.Request{}, false, err
	}
	toBefore, err := encodeBalance(codec, toBalance)
	if err != nil {
		return 0, kv.Request{}, false, err
	}
	fromAfter, err := encodeBalance(codec, fromBalance-amount)
	if err != nil {
		return 0, kv.Request{}, false, err
	}
	toAfter, err := encodeBalance(codec, toBalance+amount)
	if err != nil {
		return 0, kv.Request{}, false, err
	}
	return fromShard, kv.Request{
		Kind: kv.RequestBatch,
		Conditions: []kv.Condition{
			{Key: from, Found: true, Value: fromBefore},
			{Key: to, Found: true, Value: toBefore},
			{Key: ledgerKey, Found: false},
		},
		Ops: []kv.Op{
			{Kind: kv.OpPut, Key: from, Value: fromAfter},
			{Kind: kv.OpPut, Key: to, Value: toAfter},
			{Kind: kv.OpPut, Key: ledgerKey, Value: ledgerValue},
		},
	}, true, nil
}

func directShard(r *Router, key []byte) (ShardID, error) {
	if r == nil {
		return 0, fmt.Errorf("shard: nil router")
	}
	if err := r.ValidateUserKey(key); err != nil {
		return 0, err
	}
	return r.Shard(key)
}

func validateLedgerKey(r *Router, key []byte, want ShardID) error {
	if err := validateBasicKey(key); err != nil {
		return fmt.Errorf("shard: ledger key: %w", err)
	}
	if !bytes.HasPrefix(key, ledgerPrefix) {
		return fmt.Errorf("shard: ledger key %q must start with %q", key, ledgerPrefix)
	}
	id, err := r.parseQualified(key, len(ledgerPrefix))
	if err != nil {
		return fmt.Errorf("shard: ledger key %q: %w", key, err)
	}
	if id != want {
		return fmt.Errorf("shard: ledger key %q routes to shard %d, want %d", key, id, want)
	}
	return nil
}

func encodeBalance(codec ValueCodec, balance uint64) ([]byte, error) {
	value := codec.EncodeBalance(balance)
	if len(value) > kv.MaxValueBytes {
		return nil, fmt.Errorf("shard: encoded balance is %d bytes, cap %d", len(value), kv.MaxValueBytes)
	}
	return value, nil
}
