// Package storage implements the deterministic storage node for Stage 3.
//
// Stage 3A is the WAL-only subset: a canonical, CRC32-framed write-ahead log,
// a crash-safe append/sync pipeline, and restart recovery that rebuilds the
// in-memory state from the valid WAL prefix. Writes are acknowledged only
// after the simulator reports the sync completion, so a crash before that
// point loses the batch entirely while a crash after it preserves the batch
// atomically.
//
// Stage 3B adds memtables, SSTables, the manifest, flushes, and compaction.
// Stage 3C adds the chaos scenario and oracle invariants. The package never
// performs real file I/O: every disk operation goes through the sim.Env
// surface, and the only files it creates are its own MANIFEST, wal-NNNNNN.log,
// and sst-NNNNNN.sst names on the node's private simulated disk.
//
// WAL record framing (all integers big-endian):
//
//	0..3   magic "S3WL"
//	4..5   version 1
//	6..7   flags (bit 0 = batch, all other bits zero)
//	8..11  payload length
//	12..   payload
//	..     CRC-32 IEEE over the magic, header, and payload
//
// The payload contains batchSeq, an optional appliedIndex, an op count, and
// the ordered Put/Delete operations. A record is atomic: recovery applies all
// of its operations or none of them.
package storage

const (
	// FormatVersion is the on-disk format version for Stage 3.
	FormatVersion uint16 = 1

	manifestFile = "MANIFEST"
	walPrefix    = "wal-"
	walSuffix    = ".log"
	sstPrefix    = "sst-"
	sstSuffix    = ".sst"

	walMagic     = "S3WL"
	walVersion   = FormatVersion
	walFlagBatch = uint16(1)
	walHeaderLen = 12
	walCRCLen    = 4

	// minWALPayload is batchSeq (8) + appliedIndex (8) + opCount (4).
	minWALPayload = 20
	// maxWALPayload is the batch payload cap from the plan.
	maxWALPayload = 1 << 20

	globalMaxBatchOps   = 64
	globalMaxKeyBytes   = 256
	globalMaxValueBytes = 64 << 10

	defaultFlushBytes          = 64 << 10
	defaultFlushEntries        = 1024
	defaultWALSegmentBytes     = 256 << 10
	defaultCompactionThreshold = 4

	maxWALSegmentBytes = 4 << 20
)
