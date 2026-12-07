package mvcc

import (
	"sort"

	"mini-db/backend"
)

type revEntry struct {
	rev       backend.RevKey
	tombstone bool
}

type keyIndex struct {
	key     string
	entries []revEntry // strictly ascending Main revision; values live on disk in backend.BPlusTree
}

// treeIndex maintains an ordered in-memory B-tree mapping keys to lightweight MVCC Revision pointers,
// modeled after etcd/server/storage/mvcc/index.go and key_index.go.
type treeIndex struct {
	tree *bTree[*keyIndex]
}

func newTreeIndex() *treeIndex {
	return &treeIndex{
		tree: newBTree(defaultBTreeDegree, func(a, b *keyIndex) bool {
			return a.key < b.key
		}),
	}
}

func (ti *treeIndex) KeyCount() int {
	return ti.tree.Len()
}

func (ti *treeIndex) Put(key string, rev backend.RevKey) {
	ki, ok := ti.tree.Get(&keyIndex{key: key})
	if !ok {
		ti.tree.ReplaceOrInsert(&keyIndex{
			key:     key,
			entries: []revEntry{{rev: rev}},
		})
		return
	}
	ki.entries = append(ki.entries, revEntry{rev: rev})
}

func (ti *treeIndex) Tombstone(key string, rev backend.RevKey) {
	ki, ok := ti.tree.Get(&keyIndex{key: key})
	if !ok {
		ti.tree.ReplaceOrInsert(&keyIndex{
			key:     key,
			entries: []revEntry{{rev: rev, tombstone: true}},
		})
		return
	}
	ki.entries = append(ki.entries, revEntry{rev: rev, tombstone: true})
}

func (ti *treeIndex) LastLive(key string) (backend.RevKey, bool) {
	ki, ok := ti.tree.Get(&keyIndex{key: key})
	if !ok || len(ki.entries) == 0 {
		return backend.RevKey{}, false
	}
	last := ki.entries[len(ki.entries)-1]
	if last.tombstone {
		return backend.RevKey{}, false
	}
	return last.rev, true
}

func (ti *treeIndex) Get(key string, atRev int64) (backend.RevKey, bool) {
	if atRev <= 0 {
		return backend.RevKey{}, false
	}
	ki, ok := ti.tree.Get(&keyIndex{key: key})
	if !ok {
		return backend.RevKey{}, false
	}
	entry, found := latestRevAt(ki.entries, uint64(atRev))
	if !found || entry.tombstone {
		return backend.RevKey{}, false
	}
	return entry.rev, true
}

func (ti *treeIndex) Range(key, rangeEnd string, atRev int64) []backend.RevKey {
	if rangeEnd == "" {
		rk, ok := ti.Get(key, atRev)
		if !ok {
			return nil
		}
		return []backend.RevKey{rk}
	}

	var revs []backend.RevKey
	ti.visitRange(key, rangeEnd, func(ki *keyIndex) bool {
		if entry, ok := latestRevAt(ki.entries, uint64(atRev)); ok && !entry.tombstone {
			revs = append(revs, entry.rev)
		}
		return true
	})
	return revs
}

func (ti *treeIndex) LiveInRange(key, rangeEnd string) []backend.RevKey {
	if rangeEnd == "" {
		rk, ok := ti.LastLive(key)
		if !ok {
			return nil
		}
		return []backend.RevKey{rk}
	}

	var live []backend.RevKey
	ti.visitRange(key, rangeEnd, func(ki *keyIndex) bool {
		if len(ki.entries) == 0 {
			return true
		}
		last := ki.entries[len(ki.entries)-1]
		if !last.tombstone {
			live = append(live, last.rev)
		}
		return true
	})
	return live
}

// Compact trims revision history older than rev and returns the set of revisions <= rev
// that must remain in the on-disk B+ tree so reads at rev remain valid.
func (ti *treeIndex) Compact(rev int64) map[backend.RevKey]struct{} {
	keep := make(map[backend.RevKey]struct{})
	var toDelete []string
	target := uint64(rev)

	ti.tree.Ascend(func(ki *keyIndex) bool {
		keepIdx := -1
		for i := len(ki.entries) - 1; i >= 0; i-- {
			if ki.entries[i].rev.Main <= target {
				keepIdx = i
				break
			}
		}
		if keepIdx < 0 {
			return true
		}
		if keepIdx > 0 {
			ki.entries = append([]revEntry(nil), ki.entries[keepIdx:]...)
		}
		if len(ki.entries) == 1 && ki.entries[0].tombstone {
			toDelete = append(toDelete, ki.key)
			return true
		}
		if !ki.entries[0].tombstone {
			keep[ki.entries[0].rev] = struct{}{}
		}
		return true
	})

	for _, k := range toDelete {
		ti.tree.Delete(&keyIndex{key: k})
	}
	return keep
}

func (ti *treeIndex) visitRange(key, rangeEnd string, fn func(ki *keyIndex) bool) {
	if rangeEnd == "\x00" && key == "\x00" {
		ti.tree.Ascend(fn)
		return
	}

	ti.tree.AscendGreaterOrEqual(&keyIndex{key: key}, func(ki *keyIndex) bool {
		if rangeEnd != "\x00" && ki.key >= rangeEnd {
			return false
		}
		return fn(ki)
	})
}

func latestRevAt(entries []revEntry, rev uint64) (revEntry, bool) {
	idx := sort.Search(len(entries), func(i int) bool {
		return entries[i].rev.Main > rev
	})
	if idx == 0 {
		return revEntry{}, false
	}
	return entries[idx-1], true
}
