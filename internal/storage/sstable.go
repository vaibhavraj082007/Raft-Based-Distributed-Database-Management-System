package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"hash/fnv"
	"sort"
)

// tableState is a decoded, cached immutable table.
type tableState struct {
	info    TableInfo
	entries []memEntry
}

type sstIndexEntry struct {
	firstKey   []byte
	blockOff   uint64
	blockLen   uint32
	entryCount uint32
}

// encodeTableBlock encodes one data block:
//
//	entryCount u32, entries, crc32 over the preceding bytes.
func encodeTableBlock(entries []memEntry) []byte {
	b := make([]byte, 0, 4+len(entries)*32)
	b = appendU32(b, uint32(len(entries)))
	for _, e := range entries {
		b = appendU32(b, uint32(len(e.key)))
		b = append(b, e.key...)
		if e.value == nil {
			b = append(b, byte(OpDelete))
			b = appendU64(b, e.seq)
			continue
		}
		b = append(b, byte(OpPut))
		b = appendU64(b, e.seq)
		b = appendU32(b, uint32(len(e.value)))
		b = append(b, e.value...)
	}
	b = appendU32(b, crc32.ChecksumIEEE(b))
	return b
}

func encodedTableEntryLen(e memEntry) int {
	n := 4 + len(e.key) + 1 + 8
	if e.value != nil {
		n += 4 + len(e.value)
	}
	return n
}

// contentHash64 is FNV-1a over the canonical entry encoding. It deliberately
// differs from the block encoding: valLen is always present, including for
// tombstones.
func contentHash64(entries []memEntry) uint64 {
	h := fnv.New64a()
	var tmp [8]byte
	for _, e := range entries {
		binary.BigEndian.PutUint32(tmp[:4], uint32(len(e.key)))
		h.Write(tmp[:4])
		h.Write(e.key)
		if e.value == nil {
			h.Write([]byte{byte(OpDelete)})
		} else {
			h.Write([]byte{byte(OpPut)})
		}
		binary.BigEndian.PutUint64(tmp[:], e.seq)
		h.Write(tmp[:])
		binary.BigEndian.PutUint32(tmp[:4], uint32(len(e.value)))
		h.Write(tmp[:4])
		h.Write(e.value)
	}
	return h.Sum64()
}

func entryKindByte(e memEntry) byte {
	if e.value == nil {
		return byte(OpDelete)
	}
	return byte(OpPut)
}

// encodeSSTable builds one immutable table from sorted, unique entries and
// returns its canonical bytes and manifest metadata.
func encodeSSTable(id uint64, entries []memEntry, lim limits) ([]byte, TableInfo, error) {
	if id == 0 {
		return nil, TableInfo{}, fmt.Errorf("sstable: table ID must be positive")
	}
	if len(entries) == 0 {
		return nil, TableInfo{}, fmt.Errorf("sstable: refusing to write an empty table")
	}
	if len(entries) > int(^uint32(0)) {
		return nil, TableInfo{}, fmt.Errorf("sstable: too many entries")
	}
	minSeq, maxSeq := entries[0].seq, entries[0].seq
	tombstones := uint32(0)
	for i, e := range entries {
		if i > 0 && bytes.Compare(entries[i-1].key, e.key) >= 0 {
			return nil, TableInfo{}, fmt.Errorf("sstable: keys are not strictly ascending at entry %d", i)
		}
		if len(e.key) < 1 || len(e.key) > lim.maxKeyBytes {
			return nil, TableInfo{}, fmt.Errorf("sstable: entry %d key length %d, want 1..%d",
				i, len(e.key), lim.maxKeyBytes)
		}
		if e.seq == 0 {
			return nil, TableInfo{}, fmt.Errorf("sstable: entry %d has zero sequence", i)
		}
		if e.value != nil && len(e.value) > lim.maxValueBytes {
			return nil, TableInfo{}, fmt.Errorf("sstable: entry %d value length %d exceeds %d",
				i, len(e.value), lim.maxValueBytes)
		}
		if e.value == nil {
			tombstones++
		}
		if e.seq < minSeq {
			minSeq = e.seq
		}
		if e.seq > maxSeq {
			maxSeq = e.seq
		}
	}

	smallest := entries[0].key
	largest := entries[len(entries)-1].key
	headerLen := sstHeaderFixed + len(smallest) + len(largest) + 8 + 4 + 4

	data := make([]byte, 0, len(entries)*32)
	index := make([]sstIndexEntry, 0, len(entries)/8+1)
	var block []memEntry
	blockBytes := 0
	flushBlock := func() {
		if len(block) == 0 {
			return
		}
		encoded := encodeTableBlock(block)
		index = append(index, sstIndexEntry{
			firstKey:   block[0].key,
			blockOff:   uint64(headerLen + len(data)),
			blockLen:   uint32(len(encoded)),
			entryCount: uint32(len(block)),
		})
		data = append(data, encoded...)
		block = block[:0]
		blockBytes = 0
	}
	for _, e := range entries {
		entryLen := encodedTableEntryLen(e)
		// The block includes the leading count and trailing CRC.
		if len(block) > 0 && 4+blockBytes+entryLen+4 > sstBlockTarget {
			flushBlock()
		}
		block = append(block, e)
		blockBytes += entryLen
	}
	flushBlock()

	indexBlock := make([]byte, 0, 4+len(index)*48+4)
	indexBlock = appendU32(indexBlock, uint32(len(index)))
	for _, ie := range index {
		indexBlock = appendU32(indexBlock, uint32(len(ie.firstKey)))
		indexBlock = append(indexBlock, ie.firstKey...)
		indexBlock = appendU64(indexBlock, ie.blockOff)
		indexBlock = appendU32(indexBlock, ie.blockLen)
		indexBlock = appendU32(indexBlock, ie.entryCount)
	}
	indexBlock = appendU32(indexBlock, crc32.ChecksumIEEE(indexBlock))

	header := make([]byte, 0, headerLen)
	header = append(header, sstMagic...)
	header = appendU16(header, sstVersion)
	header = appendU16(header, 0)
	header = appendU64(header, id)
	header = appendU64(header, minSeq)
	header = appendU64(header, maxSeq)
	header = appendU64(header, contentHash64(entries))
	header = appendU32(header, uint32(len(entries)))
	header = appendU32(header, uint32(len(index)))
	header = appendU32(header, uint32(len(smallest)))
	header = appendU32(header, uint32(len(largest)))
	header = append(header, smallest...)
	header = append(header, largest...)
	header = appendU64(header, uint64(headerLen+len(data)))
	header = appendU32(header, uint32(len(indexBlock)))
	if len(header)+4 != headerLen {
		return nil, TableInfo{}, fmt.Errorf("sstable: header is %d bytes, want %d", len(header)+4, headerLen)
	}
	header = appendU32(header, crc32.ChecksumIEEE(header))

	out := make([]byte, 0, len(header)+len(data)+len(indexBlock))
	out = append(out, header...)
	out = append(out, data...)
	out = append(out, indexBlock...)
	if len(out) > maxSSTableBytes {
		return nil, TableInfo{}, fmt.Errorf("sstable: encoded size %d exceeds %d", len(out), maxSSTableBytes)
	}

	info := TableInfo{
		ID:             id,
		MinSeq:         minSeq,
		MaxSeq:         maxSeq,
		EntryCount:     uint32(len(entries)),
		TombstoneCount: tombstones,
		FileSize:       uint64(len(out)),
		ContentHash:    contentHash64(entries),
		SmallestKey:    cloneValue(smallest),
		LargestKey:     cloneValue(largest),
	}
	return out, info, nil
}

// decodeSSTable validates every checksum, offset, and metadata field before
// returning the table's entries in key order.
func decodeSSTable(data []byte, lim limits) (TableInfo, []memEntry, error) {
	if len(data) > maxSSTableBytes {
		return TableInfo{}, nil, fmt.Errorf("sstable: file is %d bytes, maximum %d", len(data), maxSSTableBytes)
	}
	if len(data) < sstHeaderFixed+8+4+4 {
		return TableInfo{}, nil, fmt.Errorf("sstable: file is %d bytes, too short", len(data))
	}
	if string(data[0:4]) != sstMagic {
		return TableInfo{}, nil, fmt.Errorf("sstable: bad magic %q", string(data[0:4]))
	}
	if v := binary.BigEndian.Uint16(data[4:6]); v != sstVersion {
		return TableInfo{}, nil, fmt.Errorf("sstable: version %d, want %d", v, sstVersion)
	}
	if flags := binary.BigEndian.Uint16(data[6:8]); flags != 0 {
		return TableInfo{}, nil, fmt.Errorf("sstable: flags %#04x, want 0", flags)
	}
	id := binary.BigEndian.Uint64(data[8:16])
	minSeq := binary.BigEndian.Uint64(data[16:24])
	maxSeq := binary.BigEndian.Uint64(data[24:32])
	contentHash := binary.BigEndian.Uint64(data[32:40])
	entryCount := binary.BigEndian.Uint32(data[40:44])
	blockCount := binary.BigEndian.Uint32(data[44:48])
	smallLen := binary.BigEndian.Uint32(data[48:52])
	largeLen := binary.BigEndian.Uint32(data[52:56])
	if id == 0 {
		return TableInfo{}, nil, fmt.Errorf("sstable: table ID is zero")
	}
	if minSeq == 0 || maxSeq < minSeq {
		return TableInfo{}, nil, fmt.Errorf("sstable: sequence range [%d,%d] is invalid", minSeq, maxSeq)
	}
	if entryCount == 0 {
		return TableInfo{}, nil, fmt.Errorf("sstable: entry count is zero")
	}
	if blockCount == 0 {
		return TableInfo{}, nil, fmt.Errorf("sstable: block count is zero")
	}
	if smallLen < 1 || int(smallLen) > lim.maxKeyBytes {
		return TableInfo{}, nil, fmt.Errorf("sstable: smallest key length %d, want 1..%d", smallLen, lim.maxKeyBytes)
	}
	if largeLen < 1 || int(largeLen) > lim.maxKeyBytes {
		return TableInfo{}, nil, fmt.Errorf("sstable: largest key length %d, want 1..%d", largeLen, lim.maxKeyBytes)
	}
	headerLen64 := int64(sstHeaderFixed) + int64(smallLen) + int64(largeLen) + 8 + 4 + 4
	if headerLen64 > int64(len(data)) {
		return TableInfo{}, nil, fmt.Errorf("sstable: header describes %d bytes, file is %d", headerLen64, len(data))
	}
	headerLen := int(headerLen64)
	smallest := data[sstHeaderFixed : sstHeaderFixed+int(smallLen)]
	largeOff := sstHeaderFixed + int(smallLen)
	largest := data[largeOff : largeOff+int(largeLen)]
	metaOff := largeOff + int(largeLen)
	indexOffset := binary.BigEndian.Uint64(data[metaOff : metaOff+8])
	indexLen := binary.BigEndian.Uint32(data[metaOff+8 : metaOff+12])
	wantHeaderCRC := binary.BigEndian.Uint32(data[headerLen-4 : headerLen])
	if got := crc32.ChecksumIEEE(data[:headerLen-4]); got != wantHeaderCRC {
		return TableInfo{}, nil, fmt.Errorf("sstable: header crc32 %08x, want %08x", got, wantHeaderCRC)
	}
	if indexOffset < uint64(headerLen) || indexOffset > uint64(len(data)) {
		return TableInfo{}, nil, fmt.Errorf("sstable: index offset %d is outside [%d,%d]", indexOffset, headerLen, len(data))
	}
	if indexLen < 4 || indexOffset+uint64(indexLen) != uint64(len(data)) {
		return TableInfo{}, nil, fmt.Errorf("sstable: index length %d does not end at file size %d", indexLen, len(data))
	}
	if bytes.Compare(smallest, largest) > 0 {
		return TableInfo{}, nil, fmt.Errorf("sstable: smallest key is greater than largest key")
	}
	indexData := data[indexOffset:]
	wantIndexCRC := binary.BigEndian.Uint32(indexData[len(indexData)-4:])
	if got := crc32.ChecksumIEEE(indexData[:len(indexData)-4]); got != wantIndexCRC {
		return TableInfo{}, nil, fmt.Errorf("sstable: index crc32 %08x, want %08x", got, wantIndexCRC)
	}
	// Each index entry carries at least 21 bytes (keyLen, one key byte,
	// blockOffset, blockLen, entryCount). Reject impossible counts before
	// allocating from an untrusted header.
	if int64(blockCount) > int64(len(indexData)-8)/21 {
		return TableInfo{}, nil, fmt.Errorf("sstable: block count %d cannot fit in the index", blockCount)
	}
	if int64(entryCount) > int64(len(data))/14 {
		return TableInfo{}, nil, fmt.Errorf("sstable: entry count %d cannot fit in the file", entryCount)
	}

	ic := walCursor{b: indexData[:len(indexData)-4]}
	gotBlocks, err := ic.u32()
	if err != nil {
		return TableInfo{}, nil, fmt.Errorf("sstable: index: %w", err)
	}
	if gotBlocks != blockCount {
		return TableInfo{}, nil, fmt.Errorf("sstable: index has %d blocks, header says %d", gotBlocks, blockCount)
	}
	index := make([]sstIndexEntry, 0, blockCount)
	for i := uint32(0); i < blockCount; i++ {
		keyLen, err := ic.u32()
		if err != nil {
			return TableInfo{}, nil, fmt.Errorf("sstable: index entry %d: %w", i, err)
		}
		if keyLen < 1 || int(keyLen) > lim.maxKeyBytes {
			return TableInfo{}, nil, fmt.Errorf("sstable: index entry %d key length %d", i, keyLen)
		}
		key, err := ic.take(int(keyLen))
		if err != nil {
			return TableInfo{}, nil, fmt.Errorf("sstable: index entry %d: %w", i, err)
		}
		off, err := ic.u64()
		if err != nil {
			return TableInfo{}, nil, fmt.Errorf("sstable: index entry %d: %w", i, err)
		}
		blen, err := ic.u32()
		if err != nil {
			return TableInfo{}, nil, fmt.Errorf("sstable: index entry %d: %w", i, err)
		}
		count, err := ic.u32()
		if err != nil {
			return TableInfo{}, nil, fmt.Errorf("sstable: index entry %d: %w", i, err)
		}
		if blen < 8 {
			return TableInfo{}, nil, fmt.Errorf("sstable: index entry %d block length %d is too small", i, blen)
		}
		if count == 0 {
			return TableInfo{}, nil, fmt.Errorf("sstable: index entry %d has zero entries", i)
		}
		if i > 0 && bytes.Compare(index[i-1].firstKey, key) >= 0 {
			return TableInfo{}, nil, fmt.Errorf("sstable: index keys are not ascending at entry %d", i)
		}
		if i == 0 && off != uint64(headerLen) {
			return TableInfo{}, nil, fmt.Errorf("sstable: first block offset %d, want %d", off, headerLen)
		}
		if i > 0 {
			want := index[i-1].blockOff + uint64(index[i-1].blockLen)
			if off != want {
				return TableInfo{}, nil, fmt.Errorf("sstable: block %d offset %d, want %d", i, off, want)
			}
		}
		index = append(index, sstIndexEntry{
			firstKey:   cloneValue(key),
			blockOff:   off,
			blockLen:   blen,
			entryCount: count,
		})
	}
	if ic.remaining() != 0 {
		return TableInfo{}, nil, fmt.Errorf("sstable: index has %d trailing bytes", ic.remaining())
	}
	if end := index[len(index)-1].blockOff + uint64(index[len(index)-1].blockLen); end != indexOffset {
		return TableInfo{}, nil, fmt.Errorf("sstable: data blocks end at %d, want %d", end, indexOffset)
	}

	entries := make([]memEntry, 0, entryCount)
	for bi, ie := range index {
		if ie.blockOff > uint64(len(data)) || uint64(ie.blockLen) > uint64(len(data)) {
			return TableInfo{}, nil, fmt.Errorf("sstable: block %d range is outside the file", bi)
		}
		start := int(ie.blockOff)
		end := start + int(ie.blockLen)
		if start < headerLen || end > int(indexOffset) {
			return TableInfo{}, nil, fmt.Errorf("sstable: block %d range [%d,%d) is outside the data region [%d,%d)",
				bi, start, end, headerLen, indexOffset)
		}
		block := data[start:end]
		wantCRC := binary.BigEndian.Uint32(block[len(block)-4:])
		if got := crc32.ChecksumIEEE(block[:len(block)-4]); got != wantCRC {
			return TableInfo{}, nil, fmt.Errorf("sstable: block %d crc32 %08x, want %08x", bi, got, wantCRC)
		}
		bc := walCursor{b: block[:len(block)-4]}
		count, err := bc.u32()
		if err != nil {
			return TableInfo{}, nil, fmt.Errorf("sstable: block %d: %w", bi, err)
		}
		if count != ie.entryCount {
			return TableInfo{}, nil, fmt.Errorf("sstable: block %d has %d entries, index says %d", bi, count, ie.entryCount)
		}
		if count == 0 {
			return TableInfo{}, nil, fmt.Errorf("sstable: block %d is empty", bi)
		}
		for j := uint32(0); j < count; j++ {
			keyLen, err := bc.u32()
			if err != nil {
				return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d: %w", bi, j, err)
			}
			if keyLen < 1 || int(keyLen) > lim.maxKeyBytes {
				return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d key length %d", bi, j, keyLen)
			}
			key, err := bc.take(int(keyLen))
			if err != nil {
				return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d: %w", bi, j, err)
			}
			kind, err := bc.u8()
			if err != nil {
				return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d: %w", bi, j, err)
			}
			if kind != byte(OpPut) && kind != byte(OpDelete) {
				return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d has kind %d", bi, j, kind)
			}
			seq, err := bc.u64()
			if err != nil {
				return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d: %w", bi, j, err)
			}
			if seq == 0 {
				return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d has zero sequence", bi, j)
			}
			var value []byte
			if kind == byte(OpPut) {
				valLen, err := bc.u32()
				if err != nil {
					return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d: %w", bi, j, err)
				}
				if int(valLen) > lim.maxValueBytes {
					return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d value length %d exceeds %d",
						bi, j, valLen, lim.maxValueBytes)
				}
				raw, err := bc.take(int(valLen))
				if err != nil {
					return TableInfo{}, nil, fmt.Errorf("sstable: block %d entry %d: %w", bi, j, err)
				}
				value = make([]byte, len(raw))
				copy(value, raw)
			}
			if len(entries) > 0 {
				prev := entries[len(entries)-1].key
				if cmp := bytes.Compare(prev, key); cmp >= 0 {
					if cmp == 0 {
						return TableInfo{}, nil, fmt.Errorf("sstable: duplicate key %q", string(key))
					}
					return TableInfo{}, nil, fmt.Errorf("sstable: keys are not sorted at entry %d", len(entries))
				}
			}
			entries = append(entries, memEntry{key: cloneValue(key), value: value, seq: seq})
		}
		if bc.remaining() != 0 {
			return TableInfo{}, nil, fmt.Errorf("sstable: block %d has %d trailing bytes", bi, bc.remaining())
		}
		if len(entries) == 0 || !bytes.Equal(ie.firstKey, entries[len(entries)-int(ie.entryCount)].key) {
			return TableInfo{}, nil, fmt.Errorf("sstable: block %d first key does not match the index", bi)
		}
	}
	if len(entries) != int(entryCount) {
		return TableInfo{}, nil, fmt.Errorf("sstable: decoded %d entries, header says %d", len(entries), entryCount)
	}
	if !bytes.Equal(entries[0].key, smallest) {
		return TableInfo{}, nil, fmt.Errorf("sstable: smallest key does not match the header")
	}
	if !bytes.Equal(entries[len(entries)-1].key, largest) {
		return TableInfo{}, nil, fmt.Errorf("sstable: largest key does not match the header")
	}
	gotHash := contentHash64(entries)
	if gotHash != contentHash {
		return TableInfo{}, nil, fmt.Errorf("sstable: content hash %016x, want %016x", gotHash, contentHash)
	}
	gotMin, gotMax := entries[0].seq, entries[0].seq
	tombstones := uint32(0)
	for _, e := range entries {
		if e.seq < gotMin {
			gotMin = e.seq
		}
		if e.seq > gotMax {
			gotMax = e.seq
		}
		if e.value == nil {
			tombstones++
		}
	}
	if gotMin != minSeq || gotMax != maxSeq {
		return TableInfo{}, nil, fmt.Errorf("sstable: sequence range [%d,%d], header says [%d,%d]",
			gotMin, gotMax, minSeq, maxSeq)
	}
	info := TableInfo{
		ID:             id,
		MinSeq:         minSeq,
		MaxSeq:         maxSeq,
		EntryCount:     entryCount,
		TombstoneCount: tombstones,
		FileSize:       uint64(len(data)),
		ContentHash:    contentHash,
		SmallestKey:    cloneValue(smallest),
		LargestKey:     cloneValue(largest),
	}
	return info, entries, nil
}

// tableGet binary-searches one table. A found tombstone is returned as
// found=true with a nil value.
func tableGet(t *tableState, key []byte) (memEntry, bool) {
	if bytes.Compare(key, t.info.SmallestKey) < 0 || bytes.Compare(key, t.info.LargestKey) > 0 {
		return memEntry{}, false
	}
	i := sort.Search(len(t.entries), func(i int) bool {
		return bytes.Compare(t.entries[i].key, key) >= 0
	})
	if i < len(t.entries) && bytes.Equal(t.entries[i].key, key) {
		return t.entries[i], true
	}
	return memEntry{}, false
}

// tableInfoEqual compares the metadata fields that a manifest records and an
// SSTable decoder can independently recompute.
func tableInfoEqual(a, b TableInfo) bool {
	return a.ID == b.ID &&
		a.MinSeq == b.MinSeq &&
		a.MaxSeq == b.MaxSeq &&
		a.EntryCount == b.EntryCount &&
		a.TombstoneCount == b.TombstoneCount &&
		a.FileSize == b.FileSize &&
		a.ContentHash == b.ContentHash &&
		bytes.Equal(a.SmallestKey, b.SmallestKey) &&
		bytes.Equal(a.LargestKey, b.LargestKey)
}
