// Package shard maps keys to independent Raft + storage + KV groups.
//
// A router is pure deterministic code: it owns the topology, the mapping from
// node IDs to shards, and the authoritative key validation used by the scenario
// and the transaction package. It never performs I/O and never consults a wall
// clock or a random source.
package shard

import (
	"bytes"
	"fmt"
	"sort"

	"raftkv/internal/kv"
	"raftkv/internal/sim"
)

const (
	// ShardReplicas is the fixed number of KV replicas in every shard.
	ShardReplicas = 5

	// MinShards and MaxShards bound the supported topologies.
	MinShards = 2
	MaxShards = 4

	// FirstClientID is the first simulator node ID reserved for clients. It is
	// greater than every server ID in every supported topology.
	FirstClientID sim.NodeID = 21
)

var (
	txnPrefix    = []byte("txn/")
	ledgerPrefix = []byte("ledger/")
	notePrefix   = []byte("note/")
)

// ShardID identifies one independent Raft group.
type ShardID uint8

// Topology is the validated shard layout.
type Topology struct {
	ShardCount int // 2..4
	Replicas   int // always ShardReplicas
}

// Router owns the deterministic topology and key mapping. Its internal maps are
// slices, never Go maps, so iteration order can never affect behavior.
type Router struct {
	topo  Topology
	nodes [][]sim.NodeID
}

// ShardNode returns the simulator node ID for replica 0..4 of shard id.
func ShardNode(id ShardID, replica int) sim.NodeID {
	return sim.NodeID(1 + int(id)*ShardReplicas + replica)
}

// NewRouter validates shardCount and builds the sorted node map.
func NewRouter(shardCount int) (*Router, error) {
	if shardCount < MinShards || shardCount > MaxShards {
		return nil, fmt.Errorf("shard: shard count %d, want %d..%d", shardCount, MinShards, MaxShards)
	}
	nodes := make([][]sim.NodeID, shardCount)
	seen := make(map[sim.NodeID]bool, shardCount*ShardReplicas)
	for shard := 0; shard < shardCount; shard++ {
		ids := make([]sim.NodeID, ShardReplicas)
		for replica := 0; replica < ShardReplicas; replica++ {
			id := ShardNode(ShardID(shard), replica)
			if seen[id] {
				return nil, fmt.Errorf("shard: duplicate node ID %d", id)
			}
			seen[id] = true
			ids[replica] = id
		}
		nodes[shard] = ids
	}
	return &Router{
		topo:  Topology{ShardCount: shardCount, Replicas: ShardReplicas},
		nodes: nodes,
	}, nil
}

// ShardCount returns the configured number of shards.
func (r *Router) ShardCount() int {
	if r == nil {
		return 0
	}
	return r.topo.ShardCount
}

// Shard maps a key to its shard. Shard-qualified txn/, ledger/, and note/ keys
// select the shard named in the key; every other key is hashed with FNV-1a.
func (r *Router) Shard(key []byte) (ShardID, error) {
	if r == nil {
		return 0, fmt.Errorf("shard: nil router")
	}
	if err := validateBasicKey(key); err != nil {
		return 0, err
	}
	if prefixLen, ok := qualifiedPrefix(key); ok {
		return r.parseQualified(key, prefixLen)
	}
	return ShardID(fnv1a64(key) % uint64(r.topo.ShardCount)), nil
}

// NodeIDs returns a copy of the sorted node IDs for one shard. An out-of-range
// shard returns nil.
func (r *Router) NodeIDs(id ShardID) []sim.NodeID {
	if r == nil || int(id) >= len(r.nodes) {
		return nil
	}
	out := make([]sim.NodeID, len(r.nodes[id]))
	copy(out, r.nodes[id])
	return out
}

// AllNodeIDs returns a copy of every server node ID in shard order.
func (r *Router) AllNodeIDs() []sim.NodeID {
	if r == nil {
		return nil
	}
	out := make([]sim.NodeID, 0, len(r.nodes)*ShardReplicas)
	for _, ids := range r.nodes {
		out = append(out, ids...)
	}
	return out
}

// ValidateUserKey accepts ordinary hashed keys and exact shard-qualified note/
// keys. Protocol keys (txn/, ledger/) and malformed note keys are rejected.
func (r *Router) ValidateUserKey(key []byte) error {
	if r == nil {
		return fmt.Errorf("shard: nil router")
	}
	if err := validateBasicKey(key); err != nil {
		return err
	}
	if bytes.HasPrefix(key, txnPrefix) || bytes.HasPrefix(key, ledgerPrefix) {
		return fmt.Errorf("shard: key %q is a protocol key, not a direct user key", key)
	}
	if bytes.HasPrefix(key, notePrefix) {
		if _, err := r.parseQualified(key, len(notePrefix)); err != nil {
			return fmt.Errorf("shard: invalid note key %q: %w", key, err)
		}
	}
	return nil
}

func validateBasicKey(key []byte) error {
	if len(key) == 0 {
		return fmt.Errorf("shard: empty key")
	}
	if len(key) > kv.MaxKeyBytes {
		return fmt.Errorf("shard: key length %d, cap %d", len(key), kv.MaxKeyBytes)
	}
	if key[0] == 0 {
		return fmt.Errorf("shard: key uses the reserved 0x00 prefix")
	}
	return nil
}

// qualifiedPrefix reports whether key starts with one of the shard-qualified
// protocol prefixes and, if so, its length.
func qualifiedPrefix(key []byte) (int, bool) {
	switch {
	case bytes.HasPrefix(key, txnPrefix):
		return len(txnPrefix), true
	case bytes.HasPrefix(key, ledgerPrefix):
		return len(ledgerPrefix), true
	case bytes.HasPrefix(key, notePrefix):
		return len(notePrefix), true
	default:
		return 0, false
	}
}

// parseQualified parses <prefix><single digit>/<non-empty rest>.
func (r *Router) parseQualified(key []byte, prefixLen int) (ShardID, error) {
	if len(key) < prefixLen+3 {
		return 0, fmt.Errorf("malformed shard-qualified key %q", key)
	}
	digit := key[prefixLen]
	if digit < '0' || digit > '9' {
		return 0, fmt.Errorf("malformed shard digit in %q", key)
	}
	if key[prefixLen+1] != '/' {
		return 0, fmt.Errorf("malformed shard-qualified key %q", key)
	}
	id := int(digit - '0')
	if id >= r.topo.ShardCount {
		return 0, fmt.Errorf("shard %d in %q is outside 0..%d", id, key, r.topo.ShardCount-1)
	}
	return ShardID(id), nil
}

// fnv1a64 is the fixed 64-bit FNV-1a hash used by the deterministic router.
func fnv1a64(key []byte) uint64 {
	const (
		offset64 = uint64(14695981039346656037)
		prime64  = uint64(1099511628211)
	)
	hash := offset64
	for _, b := range key {
		hash ^= uint64(b)
		hash *= prime64
	}
	return hash
}

// sortedKeys returns the keys of m in ascending order. Genesis uses it so the
// first invalid key it reports is deterministic.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
