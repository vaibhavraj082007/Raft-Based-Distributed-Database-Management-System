package storage

import (
	"bytes"
	"fmt"
	"sort"

	"raftkv/internal/sim"
)

type compactState struct {
	data         []byte
	info         TableInfo
	entries      []memEntry
	newManifest  manifestState
	manifestData []byte
}

type mergeVersion struct {
	key     []byte
	value   []byte
	seq     uint64
	tableID uint64
}

// mergeTables performs a deterministic full merge. When dropTombstones is
// true the caller must have included every older table, because a dropped
// tombstone can otherwise resurrect a value. For a partial merge the caller
// passes false and tombstones are preserved.
func mergeTables(tables []*tableState, dropTombstones bool) []memEntry {
	total := 0
	for _, t := range tables {
		total += len(t.entries)
	}
	versions := make([]mergeVersion, 0, total)
	for _, t := range tables {
		for _, e := range t.entries {
			versions = append(versions, mergeVersion{
				key:     e.key,
				value:   e.value,
				seq:     e.seq,
				tableID: t.info.ID,
			})
		}
	}
	sort.Slice(versions, func(i, j int) bool {
		if c := bytes.Compare(versions[i].key, versions[j].key); c != 0 {
			return c < 0
		}
		if versions[i].seq != versions[j].seq {
			return versions[i].seq > versions[j].seq
		}
		return versions[i].tableID > versions[j].tableID
	})
	out := make([]memEntry, 0, len(versions))
	for i := 0; i < len(versions); {
		j := i + 1
		for j < len(versions) && bytes.Equal(versions[j].key, versions[i].key) {
			j++
		}
		winner := versions[i]
		if !(dropTombstones && winner.value == nil) {
			out = append(out, memEntry{
				key:   cloneValue(winner.key),
				value: cloneValue(winner.value),
				seq:   winner.seq,
			})
		}
		i = j
	}
	return out
}

// startCompaction merges every live table into at most one new table. An empty
// result is represented by an empty live-table list in the new manifest.
func (n *Node) startCompaction() {
	if n.pendingFlush != nil || n.pendingCompact != nil {
		panic(fmt.Sprintf("storage: node %d started compaction while a pipeline was busy", n.id))
	}
	entries := mergeTables(n.tables, true)

	m := n.committedManifest()
	m.Generation++
	m.NextWALID = n.nextWALID
	// Full compaction replaces the entire live set. An all-tombstone merge
	// yields no table at all, which is different from keeping the old set.
	m.Tables = nil
	var data []byte
	var info TableInfo
	if len(entries) > 0 {
		id := n.nextSSTID
		n.nextSSTID++
		var err error
		data, info, err = encodeSSTable(id, entries, n.lim)
		if err != nil {
			panic(fmt.Sprintf("storage: node %d encoding compaction table %d: %v", n.id, id, err))
		}
		m.Tables = []TableInfo{cloneTableInfo(info)}
	}
	m.NextSSTID = n.nextSSTID
	manifestData, err := encodeManifest(m, n.lim)
	if err != nil {
		panic(fmt.Sprintf("storage: node %d encoding compaction manifest: %v", n.id, err))
	}
	n.pendingCompact = &compactState{
		data:         data,
		info:         info,
		entries:      entries,
		newManifest:  m,
		manifestData: manifestData,
	}
	n.busy = true
	if len(data) > 0 {
		tag := n.issue(PhaseCompactWrite, sim.IOReplace)
		n.env.Replace(tag, sstName(info.ID), data)
		return
	}
	tag := n.issue(PhaseCompactManifestWrite, sim.IOReplace)
	n.env.Replace(tag, manifestFile, manifestData)
}

func (n *Node) handleCompactWrite(sim.IOEvent) {
	if n.pendingCompact == nil {
		panic(fmt.Sprintf("storage: node %d compaction write completion without a compaction", n.id))
	}
	tag := n.issue(PhaseCompactSync, sim.IOSync)
	n.env.SyncFile(tag, sstName(n.pendingCompact.info.ID))
}

func (n *Node) handleCompactSync(sim.IOEvent) {
	if n.pendingCompact == nil {
		panic(fmt.Sprintf("storage: node %d compaction sync completion without a compaction", n.id))
	}
	tag := n.issue(PhaseCompactManifestWrite, sim.IOReplace)
	n.env.Replace(tag, manifestFile, n.pendingCompact.manifestData)
}

func (n *Node) handleCompactManifestWrite(sim.IOEvent) {
	if n.pendingCompact == nil {
		panic(fmt.Sprintf("storage: node %d compaction manifest write completion without a compaction", n.id))
	}
	tag := n.issue(PhaseCompactManifestSync, sim.IOSync)
	n.env.SyncFile(tag, manifestFile)
}

// handleCompactManifestSync is the compaction commit point.
func (n *Node) handleCompactManifestSync(sim.IOEvent) {
	cs := n.pendingCompact
	if cs == nil {
		panic(fmt.Sprintf("storage: node %d compaction manifest sync completion without a compaction", n.id))
	}
	n.pendingCompact = nil
	if len(cs.entries) > 0 {
		n.tables = []*tableState{{info: cs.info, entries: cs.entries}}
	} else {
		n.tables = nil
	}
	n.manifestGeneration = cs.newManifest.Generation
	n.manifestAppliedIndex = cs.newManifest.AppliedIndex
	if n.appliedIndex < n.manifestAppliedIndex {
		n.appliedIndex = n.manifestAppliedIndex
	}
	n.compactions++
	n.settlePipeline()
}
