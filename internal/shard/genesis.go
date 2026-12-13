package shard

import (
	"fmt"

	"raftkv/internal/kv"
)

// Genesis partitions deterministic initial KV state into one map per shard.
//
// Input keys are visited in sorted order; every key must be a direct user key.
// Each output map is a fresh copy, so later mutation of the input cannot change
// a shard's initial state. Every supported topology must receive at least one
// key.
func Genesis(router *Router, state map[string][]byte) ([]map[string][]byte, error) {
	if router == nil {
		return nil, fmt.Errorf("shard: nil router")
	}
	out := make([]map[string][]byte, router.ShardCount())
	for i := range out {
		out[i] = make(map[string][]byte)
	}
	for _, key := range sortedKeys(state) {
		value := state[key]
		if err := router.ValidateUserKey([]byte(key)); err != nil {
			return nil, fmt.Errorf("shard: genesis key %q: %w", key, err)
		}
		if len(value) > kv.MaxValueBytes {
			return nil, fmt.Errorf("shard: genesis value for %q is %d bytes, cap %d", key, len(value), kv.MaxValueBytes)
		}
		id, err := router.Shard([]byte(key))
		if err != nil {
			return nil, fmt.Errorf("shard: genesis key %q: %w", key, err)
		}
		out[int(id)][key] = append([]byte(nil), value...)
	}
	total := 0
	for id, shardState := range out {
		if len(shardState) == 0 {
			return nil, fmt.Errorf("shard: genesis leaves shard %d empty", id)
		}
		total += len(shardState)
	}
	if total != len(state) {
		return nil, fmt.Errorf("shard: genesis copied %d keys, input has %d", total, len(state))
	}
	return out, nil
}
