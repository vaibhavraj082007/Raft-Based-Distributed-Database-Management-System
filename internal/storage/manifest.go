package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// manifestState is the durable LSM commit point. Generation 0 is the
// in-memory "no manifest yet" state and is never encoded.
type manifestState struct {
	Generation     uint64
	LastFlushedSeq uint64
	AppliedIndex   uint64
	NextSSTID      uint64
	NextWALID      uint64
	Tables         []TableInfo
}

func validateManifestState(m manifestState, lim limits) error {
	if m.Generation < 1 {
		return fmt.Errorf("manifest: generation must be positive")
	}
	if m.NextSSTID < 1 {
		return fmt.Errorf("manifest: nextSSTID must be positive")
	}
	if m.NextWALID < 1 {
		return fmt.Errorf("manifest: nextWALID must be positive")
	}
	maxID := uint64(0)
	for i, t := range m.Tables {
		if i > 0 && t.ID <= m.Tables[i-1].ID {
			return fmt.Errorf("manifest: tables are not strictly ordered at entry %d", i)
		}
		if t.ID > maxID {
			maxID = t.ID
		}
		if t.ID == 0 {
			return fmt.Errorf("manifest: table %d has zero ID", i)
		}
		if t.MinSeq == 0 || t.MaxSeq < t.MinSeq {
			return fmt.Errorf("manifest: table %d sequence range [%d,%d] is invalid", t.ID, t.MinSeq, t.MaxSeq)
		}
		if t.MaxSeq > m.LastFlushedSeq {
			return fmt.Errorf("manifest: table %d maxSeq %d exceeds lastFlushedSeq %d",
				t.ID, t.MaxSeq, m.LastFlushedSeq)
		}
		if t.EntryCount == 0 {
			return fmt.Errorf("manifest: table %d has zero entries", t.ID)
		}
		if t.TombstoneCount > t.EntryCount {
			return fmt.Errorf("manifest: table %d has %d tombstones for %d entries",
				t.ID, t.TombstoneCount, t.EntryCount)
		}
		if t.FileSize == 0 {
			return fmt.Errorf("manifest: table %d has zero file size", t.ID)
		}
		if len(t.SmallestKey) < 1 || len(t.SmallestKey) > lim.maxKeyBytes {
			return fmt.Errorf("manifest: table %d smallest key length %d, want 1..%d",
				t.ID, len(t.SmallestKey), lim.maxKeyBytes)
		}
		if len(t.LargestKey) < 1 || len(t.LargestKey) > lim.maxKeyBytes {
			return fmt.Errorf("manifest: table %d largest key length %d, want 1..%d",
				t.ID, len(t.LargestKey), lim.maxKeyBytes)
		}
		if bytes.Compare(t.SmallestKey, t.LargestKey) > 0 {
			return fmt.Errorf("manifest: table %d smallest key is greater than largest key", t.ID)
		}
	}
	if len(m.Tables) > 0 && m.NextSSTID <= maxID {
		return fmt.Errorf("manifest: nextSSTID %d is not above table ID %d", m.NextSSTID, maxID)
	}
	return nil
}

// encodeManifest writes the canonical single-file manifest.
func encodeManifest(m manifestState, lim limits) ([]byte, error) {
	if err := validateManifestState(m, lim); err != nil {
		return nil, err
	}
	b := make([]byte, 0, manifestHeaderFixed+len(m.Tables)*64+4)
	b = append(b, manifestMagic...)
	b = appendU16(b, manifestVersion)
	b = appendU16(b, 0)
	b = appendU64(b, m.Generation)
	b = appendU64(b, m.LastFlushedSeq)
	b = appendU64(b, m.AppliedIndex)
	b = appendU64(b, m.NextSSTID)
	b = appendU64(b, m.NextWALID)
	b = appendU32(b, uint32(len(m.Tables)))
	for _, t := range m.Tables {
		b = appendU64(b, t.ID)
		b = appendU64(b, t.MinSeq)
		b = appendU64(b, t.MaxSeq)
		b = appendU32(b, t.EntryCount)
		b = appendU32(b, t.TombstoneCount)
		b = appendU64(b, t.FileSize)
		b = appendU64(b, t.ContentHash)
		b = appendU32(b, uint32(len(t.SmallestKey)))
		b = append(b, t.SmallestKey...)
		b = appendU32(b, uint32(len(t.LargestKey)))
		b = append(b, t.LargestKey...)
	}
	if len(b) > maxManifestBytes {
		return nil, fmt.Errorf("manifest: encoded size %d exceeds %d", len(b), maxManifestBytes)
	}
	b = appendU32(b, crc32.ChecksumIEEE(b))
	return b, nil
}

// decodeManifest validates the manifest CRC and every field, then returns the
// canonical in-memory state.
func decodeManifest(data []byte, lim limits) (manifestState, error) {
	if len(data) > maxManifestBytes {
		return manifestState{}, fmt.Errorf("manifest: file is %d bytes, maximum %d", len(data), maxManifestBytes)
	}
	if len(data) < manifestHeaderFixed+4 {
		return manifestState{}, fmt.Errorf("manifest: file is %d bytes, too short", len(data))
	}
	if string(data[0:4]) != manifestMagic {
		return manifestState{}, fmt.Errorf("manifest: bad magic %q", string(data[0:4]))
	}
	if v := binary.BigEndian.Uint16(data[4:6]); v != manifestVersion {
		return manifestState{}, fmt.Errorf("manifest: version %d, want %d", v, manifestVersion)
	}
	if flags := binary.BigEndian.Uint16(data[6:8]); flags != 0 {
		return manifestState{}, fmt.Errorf("manifest: flags %#04x, want 0", flags)
	}
	wantCRC := binary.BigEndian.Uint32(data[len(data)-4:])
	if got := crc32.ChecksumIEEE(data[:len(data)-4]); got != wantCRC {
		return manifestState{}, fmt.Errorf("manifest: crc32 %08x, want %08x", got, wantCRC)
	}
	c := walCursor{b: data[:len(data)-4], off: 8}
	generation, err := c.u64()
	if err != nil {
		return manifestState{}, fmt.Errorf("manifest: %w", err)
	}
	lastFlushed, err := c.u64()
	if err != nil {
		return manifestState{}, fmt.Errorf("manifest: %w", err)
	}
	applied, err := c.u64()
	if err != nil {
		return manifestState{}, fmt.Errorf("manifest: %w", err)
	}
	nextSST, err := c.u64()
	if err != nil {
		return manifestState{}, fmt.Errorf("manifest: %w", err)
	}
	nextWAL, err := c.u64()
	if err != nil {
		return manifestState{}, fmt.Errorf("manifest: %w", err)
	}
	count, err := c.u32()
	if err != nil {
		return manifestState{}, fmt.Errorf("manifest: %w", err)
	}
	if int(count) > c.remaining()/36 {
		return manifestState{}, fmt.Errorf("manifest: live table count %d cannot fit in %d bytes", count, c.remaining())
	}
	tables := make([]TableInfo, 0, count)
	for i := uint32(0); i < count; i++ {
		id, err := c.u64()
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		minSeq, err := c.u64()
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		maxSeq, err := c.u64()
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		entryCount, err := c.u32()
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		tombstones, err := c.u32()
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		fileSize, err := c.u64()
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		contentHash, err := c.u64()
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		smallLen, err := c.u32()
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		if smallLen < 1 || int(smallLen) > lim.maxKeyBytes {
			return manifestState{}, fmt.Errorf("manifest: table %d smallest key length %d", id, smallLen)
		}
		small, err := c.take(int(smallLen))
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		largeLen, err := c.u32()
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		if largeLen < 1 || int(largeLen) > lim.maxKeyBytes {
			return manifestState{}, fmt.Errorf("manifest: table %d largest key length %d", id, largeLen)
		}
		large, err := c.take(int(largeLen))
		if err != nil {
			return manifestState{}, fmt.Errorf("manifest: table %d: %w", i, err)
		}
		tables = append(tables, TableInfo{
			ID:             id,
			MinSeq:         minSeq,
			MaxSeq:         maxSeq,
			EntryCount:     entryCount,
			TombstoneCount: tombstones,
			FileSize:       fileSize,
			ContentHash:    contentHash,
			SmallestKey:    cloneValue(small),
			LargestKey:     cloneValue(large),
		})
	}
	if c.remaining() != 0 {
		return manifestState{}, fmt.Errorf("manifest: %d trailing bytes", c.remaining())
	}
	m := manifestState{
		Generation:     generation,
		LastFlushedSeq: lastFlushed,
		AppliedIndex:   applied,
		NextSSTID:      nextSST,
		NextWALID:      nextWAL,
		Tables:         tables,
	}
	if err := validateManifestState(m, lim); err != nil {
		return manifestState{}, err
	}
	return m, nil
}

func cloneTableInfo(t TableInfo) TableInfo {
	return TableInfo{
		ID:             t.ID,
		MinSeq:         t.MinSeq,
		MaxSeq:         t.MaxSeq,
		EntryCount:     t.EntryCount,
		TombstoneCount: t.TombstoneCount,
		FileSize:       t.FileSize,
		ContentHash:    t.ContentHash,
		SmallestKey:    cloneValue(t.SmallestKey),
		LargestKey:     cloneValue(t.LargestKey),
	}
}
