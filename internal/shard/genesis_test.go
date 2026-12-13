package shard

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"raftkv/internal/kv"
)

func TestGenesisPartitionsAccounts(t *testing.T) {
	wantCounts := map[int][]int{
		2: {50, 50},
		3: {31, 35, 34},
		4: {25, 25, 25, 25},
	}
	for count, want := range wantCounts {
		router, err := NewRouter(count)
		if err != nil {
			t.Fatal(err)
		}
		state := accountState(100)
		shards, err := Genesis(router, state)
		if err != nil {
			t.Fatalf("Genesis(%d shards): %v", count, err)
		}
		got := make([]int, len(shards))
		seen := make(map[string]bool)
		for id, shardState := range shards {
			got[id] = len(shardState)
			for key, value := range shardState {
				if seen[key] {
					t.Fatalf("Genesis(%d shards) duplicated key %q", count, key)
				}
				seen[key] = true
				wantShard, err := router.Shard([]byte(key))
				if err != nil {
					t.Fatalf("Shard(%q): %v", key, err)
				}
				if wantShard != ShardID(id) {
					t.Fatalf("key %q in shard %d, router says %d", key, id, wantShard)
				}
				if !bytes.Equal(value, state[key]) {
					t.Fatalf("key %q value = %x, want %x", key, value, state[key])
				}
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("Genesis(%d shards) counts = %v, want %v", count, got, want)
		}
		if len(seen) != len(state) {
			t.Fatalf("Genesis(%d shards) copied %d keys, want %d", count, len(seen), len(state))
		}
	}
}

func TestGenesisCopiesValues(t *testing.T) {
	router, err := NewRouter(2)
	if err != nil {
		t.Fatal(err)
	}
	state := accountState(2)
	shards, err := Genesis(router, state)
	if err != nil {
		t.Fatal(err)
	}
	var key string
	for k := range state {
		key = k
		break
	}
	for _, shardState := range shards {
		if value, ok := shardState[key]; ok {
			state[key][0] ^= 0xff
			if bytes.Equal(value, state[key]) {
				t.Fatalf("Genesis aliased the input value for %q", key)
			}
			return
		}
	}
	t.Fatalf("key %q missing from every shard", key)
}

func TestGenesisErrors(t *testing.T) {
	router, err := NewRouter(3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Genesis(nil, map[string][]byte{"a": {1}}); err == nil {
		t.Fatalf("Genesis(nil router) succeeded")
	}
	if _, err := Genesis(router, nil); err == nil {
		t.Fatalf("Genesis(nil state) succeeded")
	}
	if _, err := Genesis(router, map[string][]byte{"a": {1}}); err == nil {
		t.Fatalf("Genesis with empty shards succeeded")
	}
	invalidKeys := []string{
		"txn/0/a", "ledger/0/a", "note/", "note/0", "note/3/a", "",
	}
	for _, key := range invalidKeys {
		if _, err := Genesis(router, map[string][]byte{key: {1}}); err == nil {
			t.Errorf("Genesis with key %q succeeded, want error", key)
		}
	}
	tooLong := string(bytes.Repeat([]byte("a"), kv.MaxKeyBytes+1))
	if _, err := Genesis(router, map[string][]byte{tooLong: {1}}); err == nil {
		t.Errorf("Genesis with overlong key succeeded")
	}
	if _, err := Genesis(router, map[string][]byte{
		"acct/000": bytes.Repeat([]byte{1}, kv.MaxValueBytes+1),
	}); err == nil {
		t.Errorf("Genesis with oversized value succeeded")
	}
}

func accountState(n int) map[string][]byte {
	var value [8]byte
	binary.BigEndian.PutUint64(value[:], 1000)
	state := make(map[string][]byte, n)
	for i := 0; i < n; i++ {
		state[fmt.Sprintf("acct/%03d", i)] = append([]byte(nil), value[:]...)
	}
	return state
}
