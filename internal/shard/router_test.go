package shard

import (
	"bytes"
	"reflect"
	"testing"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

func TestNewRouter(t *testing.T) {
	for count := MinShards; count <= MaxShards; count++ {
		router, err := NewRouter(count)
		if err != nil {
			t.Fatalf("NewRouter(%d): %v", count, err)
		}
		if router.ShardCount() != count {
			t.Fatalf("ShardCount = %d, want %d", router.ShardCount(), count)
		}
		if got := router.NodeIDs(ShardID(count)); got != nil {
			t.Fatalf("NodeIDs(%d) = %v, want nil", count, got)
		}
	}
	for _, count := range []int{-1, 0, 1, 5, 64} {
		if _, err := NewRouter(count); err == nil {
			t.Fatalf("NewRouter(%d) succeeded, want error", count)
		}
	}
}

func TestShardNode(t *testing.T) {
	tests := []struct {
		shard   ShardID
		replica int
		want    sim.NodeID
	}{
		{0, 0, 1}, {0, 4, 5},
		{1, 0, 6}, {1, 4, 10},
		{2, 0, 11}, {2, 4, 15},
		{3, 0, 16}, {3, 4, 20},
	}
	for _, tt := range tests {
		if got := ShardNode(tt.shard, tt.replica); got != tt.want {
			t.Fatalf("ShardNode(%d, %d) = %d, want %d", tt.shard, tt.replica, got, tt.want)
		}
	}
}

func TestRouterConfigMap(t *testing.T) {
	want := map[int][][]sim.NodeID{
		2: {
			{1, 2, 3, 4, 5},
			{6, 7, 8, 9, 10},
		},
		3: {
			{1, 2, 3, 4, 5},
			{6, 7, 8, 9, 10},
			{11, 12, 13, 14, 15},
		},
		4: {
			{1, 2, 3, 4, 5},
			{6, 7, 8, 9, 10},
			{11, 12, 13, 14, 15},
			{16, 17, 18, 19, 20},
		},
	}
	for count, wantShards := range want {
		router, err := NewRouter(count)
		if err != nil {
			t.Fatalf("NewRouter(%d): %v", count, err)
		}
		seen := make(map[sim.NodeID]bool)
		var all []sim.NodeID
		for shard, wantIDs := range wantShards {
			got := router.NodeIDs(ShardID(shard))
			if !reflect.DeepEqual(got, wantIDs) {
				t.Fatalf("shards=%d shard=%d nodes = %v, want %v", count, shard, got, wantIDs)
			}
			all = append(all, got...)
			for _, id := range got {
				if seen[id] {
					t.Fatalf("shards=%d duplicate node ID %d", count, id)
				}
				seen[id] = true
			}
		}
		if got := router.AllNodeIDs(); !reflect.DeepEqual(got, all) {
			t.Fatalf("shards=%d AllNodeIDs = %v, want %v", count, got, all)
		}
		for i := 1; i < len(all); i++ {
			if all[i-1] >= all[i] {
				t.Fatalf("shards=%d node IDs not strictly sorted: %v", count, all)
			}
		}
		if len(seen) != count*ShardReplicas {
			t.Fatalf("shards=%d unique servers = %d, want %d", count, len(seen), count*ShardReplicas)
		}
		for id := range seen {
			if id >= FirstClientID {
				t.Fatalf("server ID %d overlaps client IDs starting at %d", id, FirstClientID)
			}
		}
		if FirstClientID != 21 {
			t.Fatalf("FirstClientID = %d, want 21", FirstClientID)
		}
	}
}

func TestRouterNodeIDsReturnsCopy(t *testing.T) {
	router, err := NewRouter(3)
	if err != nil {
		t.Fatal(err)
	}
	ids := router.NodeIDs(1)
	ids[0] = 99
	if got := router.NodeIDs(1)[0]; got != 6 {
		t.Fatalf("mutating NodeIDs result changed router: first ID = %d", got)
	}
	all := router.AllNodeIDs()
	all[0] = 99
	if got := router.AllNodeIDs()[0]; got != 1 {
		t.Fatalf("mutating AllNodeIDs result changed router: first ID = %d", got)
	}
}

func TestShardHashesNormalKeys(t *testing.T) {
	tests := []struct {
		key  string
		want [5]ShardID // index 0 unused; 2, 3, 4 shards
	}{
		{"acct/000", [5]ShardID{0, 0, 1, 1, 1}},
		{"acct/001", [5]ShardID{0, 0, 0, 0, 2}},
		{"acct/099", [5]ShardID{0, 0, 1, 2, 3}},
		{"user/alice", [5]ShardID{0, 0, 1, 2, 1}},
		{"note", [5]ShardID{0, 0, 1, 0, 1}},
		{"txnfoo", [5]ShardID{0, 0, 1, 2, 3}},
	}
	for _, tt := range tests {
		for count := MinShards; count <= MaxShards; count++ {
			router, err := NewRouter(count)
			if err != nil {
				t.Fatal(err)
			}
			got, err := router.Shard([]byte(tt.key))
			if err != nil {
				t.Fatalf("Shard(%q) with %d shards: %v", tt.key, count, err)
			}
			if got != tt.want[count] {
				t.Fatalf("Shard(%q) with %d shards = %d, want %d", tt.key, count, got, tt.want[count])
			}
		}
	}
}

func TestShardQualifiedKeys(t *testing.T) {
	router, err := NewRouter(3)
	if err != nil {
		t.Fatal(err)
	}
	valid := []struct {
		key  string
		want ShardID
	}{
		{"txn/0/0001/00000000000000000001/intent", 0},
		{"txn/2/x", 2},
		{"ledger/1/0001/00000000000000000001", 1},
		{"note/0/a", 0},
	}
	for _, tt := range valid {
		got, err := router.Shard([]byte(tt.key))
		if err != nil {
			t.Fatalf("Shard(%q): %v", tt.key, err)
		}
		if got != tt.want {
			t.Fatalf("Shard(%q) = %d, want %d", tt.key, got, tt.want)
		}
	}

	malformed := []string{
		"txn/", "txn/0", "txn/0/", "txn//x", "txn/00/x", "txn/x/x",
		"txn/3/x", "txn/-1/x", "txn/ 0/x",
		"ledger/", "ledger/1", "ledger/1/", "ledger//x", "ledger/10/x",
		"ledger/3/x", "ledger/one/x",
		"note/", "note/1", "note/1/", "note//x", "note/01/x", "note/3/x",
	}
	for _, key := range malformed {
		if _, err := router.Shard([]byte(key)); err == nil {
			t.Errorf("Shard(%q) succeeded, want malformed-key error", key)
		}
	}
}

func TestShardRejectsInvalidBasicKeys(t *testing.T) {
	router, err := NewRouter(3)
	if err != nil {
		t.Fatal(err)
	}
	tooLong := bytes.Repeat([]byte("a"), kv.MaxKeyBytes+1)
	invalid := [][]byte{nil, {}, {0}, {0, 'a'}, tooLong}
	for _, key := range invalid {
		if _, err := router.Shard(key); err == nil {
			t.Errorf("Shard(%q) succeeded, want error", key)
		}
		if err := router.ValidateUserKey(key); err == nil {
			t.Errorf("ValidateUserKey(%q) succeeded, want error", key)
		}
	}

	atLimit := bytes.Repeat([]byte("a"), kv.MaxKeyBytes)
	if _, err := router.Shard(atLimit); err != nil {
		t.Fatalf("Shard(max-length key): %v", err)
	}
}

func TestValidateUserKey(t *testing.T) {
	router, err := NewRouter(3)
	if err != nil {
		t.Fatal(err)
	}
	valid := []string{
		"acct/000", "user/alice", "note", "txnfoo", "noteworthy/x",
		"note/0/a", "note/1/hello", "note/2/...",
	}
	for _, key := range valid {
		if err := router.ValidateUserKey([]byte(key)); err != nil {
			t.Errorf("ValidateUserKey(%q): %v", key, err)
		}
	}
	invalid := []string{
		"txn/0/a", "txn/1/a", "ledger/0/a", "ledger/2/a",
		"note/", "note/0", "note/0/", "note/00/x", "note/3/x", "note/x/y",
	}
	for _, key := range invalid {
		if err := router.ValidateUserKey([]byte(key)); err == nil {
			t.Errorf("ValidateUserKey(%q) succeeded, want error", key)
		}
	}
	tooLongNote := "note/0/" + string(bytes.Repeat([]byte("a"), kv.MaxKeyBytes))
	if err := router.ValidateUserKey([]byte(tooLongNote)); err == nil {
		t.Errorf("ValidateUserKey(overlong note) succeeded, want error")
	}
}

func TestRouterNil(t *testing.T) {
	var router *Router
	if router.ShardCount() != 0 {
		t.Fatalf("nil ShardCount = %d", router.ShardCount())
	}
	if router.NodeIDs(0) != nil || router.AllNodeIDs() != nil {
		t.Fatalf("nil router returned node IDs")
	}
	if _, err := router.Shard([]byte("a")); err == nil {
		t.Fatalf("nil router Shard succeeded")
	}
	if err := router.ValidateUserKey([]byte("a")); err == nil {
		t.Fatalf("nil router ValidateUserKey succeeded")
	}
}
