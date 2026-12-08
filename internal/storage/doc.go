// Package storage implements the deterministic storage node for Stage 3.
//
// The engine is a small LSM tree: writes are appended to a CRC32-framed WAL and
// applied to a sorted memtable. Crossing a size or entry threshold freezes the
// memtable and flushes it to an immutable, checksummed SSTable. A single
// MANIFEST file is the commit point for the live table set, the WAL watermark
// (lastFlushedSeq), and the durable applied index. Full compaction merges every
// live table, drops shadowed versions, and drops tombstones only when every
// older table participates.
//
// Writes are acknowledged only after the simulator reports the WAL sync
// completion, so a crash before that point loses the batch entirely while a
// crash after it preserves the batch atomically. Flush and compaction follow
// the strict ordering: new SSTable durable, new manifest durable, then the new
// table set becomes live in memory. Old SSTables and WAL segments are logically
// retired rather than physically deleted because the simulator has no delete
// operation; recovery ignores files not referenced by the durable manifest and
// skips WAL records at or below lastFlushedSeq.
//
// The package never performs real file I/O: every disk operation goes through
// the sim.Env surface, and the only files it creates are its own MANIFEST,
// wal-NNNNNN.log, and sst-NNNNNN.sst names on the node's private simulated
// disk.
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
//
// SSTable families are described in sstable.go and manifest.go; both use a
// header CRC, per-block CRC32, and a canonical content hash where applicable.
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

	sstMagic        = "S3ST"
	sstVersion      = FormatVersion
	sstHeaderFixed  = 56
	sstBlockTarget  = 4 << 10
	maxSSTableBytes = 8 << 20

	manifestMagic       = "S3MF"
	manifestVersion     = FormatVersion
	manifestHeaderFixed = 52
	maxManifestBytes    = 1 << 20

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
