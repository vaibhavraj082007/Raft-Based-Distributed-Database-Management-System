// Package kv implements the Stage 4 linearizable replicated key-value store.
//
// One KV node embeds an approved Raft actor and an approved storage actor on a
// single simulated disk. Files are namespaced under raft/ and store/ so the two
// subsystems cannot sync each other's bytes. Storage recovers and any initial
// state is made durable before Raft starts.
//
// Commands are replicated through the Raft log. A Get is an ordinary log entry,
// so its linearization point is its apply position. Every applied command is
// deduplicated by (ClientID, Seq): the first application emits the user
// mutation plus a durable dedup record, and later applications of the same
// logical operation return the cached result without mutating state.
//
// For every Raft index the KV node submits exactly one storage batch with
// AppliedIndex set to that index. The response is sent only after storage
// reports the batch durable. If a crash loses the response but not the batch, a
// retry is answered from the durable dedup record. If the batch is lost, Raft
// replays the entry above the recovered applied watermark.
//
// The package is deterministic: no goroutines, channels, wall clocks, or
// unsorted map iteration influence behavior.
package kv
