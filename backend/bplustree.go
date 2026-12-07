package backend

import (
	"encoding/binary"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"
)

const (
	defaultMaxInternalKeys = (PageSize - nodeHeaderSize - 8) / (16 + 8) // 169 keys, fanout 170
	defaultMaxLeafBytes    = PageSize - nodeHeaderSize                  // 4072 bytes
	leafRecordHeaderSize   = 21                                         // [key:16][valLen:4][inlineFlag:1]
	defaultBatchLimit      = 100
)

// Options configures the on-disk Copy-on-Write B+ tree.
type Options struct {
	Sync            bool          // fsync file on commit
	MaxInternalKeys int           // <= 0 uses defaultMaxInternalKeys (169)
	MaxLeafBytes    int           // <= 0 uses defaultMaxLeafBytes (4072)
	PageCacheSize   int           // 0 uses defaultPageCacheSize (256 pages); < 0 disables cache
	BatchInterval   time.Duration // > 0 enables periodic group commit; 0 commits every Update immediately
	BatchLimit      int           // max uncommitted ops before triggering an immediate batch flush (default 100)
}

type internalNode struct {
	keys     []RevKey
	children []uint64 // len(children) == len(keys) + 1
}

type leafEntry struct {
	key          RevKey
	valLen       uint32
	overflow     bool
	inlineVal    []byte
	overflowPage uint64
}

func (e leafEntry) encodedSize() int {
	if e.overflow {
		return leafRecordHeaderSize + 8
	}
	return leafRecordHeaderSize + len(e.inlineVal)
}

type leafNode struct {
	entries []leafEntry
}

func (n *leafNode) payloadSize() int {
	total := 0
	for _, e := range n.entries {
		total += e.encodedSize()
	}
	return total
}

type pathStep struct {
	pageID   uint64
	childIdx int
}

// Tx represents a write transaction inside BPlusTree.Update.
// All mutations within Tx share a single CoW batch and dual-Meta-Page commit.
type Tx struct {
	tree *BPlusTree
}

// Put inserts or overwrites key with value within the transaction.
func (tx *Tx) Put(key RevKey, value []byte) error {
	return tx.tree.putLocked(key, value)
}

// Delete removes key within the transaction.
func (tx *Tx) Delete(key RevKey) (bool, error) {
	return tx.tree.deleteLocked(key)
}

// SetConsistentIndex updates the Meta Page's consistent WAL/Raft index within the transaction.
func (tx *Tx) SetConsistentIndex(idx uint64) {
	tx.tree.pager.meta.ConsistentIndex = idx
	tx.tree.pager.dirty = true
}

// SetCompactRev updates the Meta Page's compaction revision within the transaction.
func (tx *Tx) SetCompactRev(rev int64) {
	tx.tree.pager.meta.CompactRev = rev
	tx.tree.pager.dirty = true
}

// BPlusTree is a 4 KiB page-based Copy-on-Write B+ tree with dual Meta Pages (Page 0/1),
// persistent Freelist page recycling, an LRU page cache, and optional periodic batch commits.
type BPlusTree struct {
	mu              sync.RWMutex
	pager           *pager
	maxInternalKeys int
	maxLeafBytes    int

	batchInterval time.Duration
	batchLimit    int
	pendingOps    int
	stopBatch     chan struct{}
	batchDone     chan struct{}
	closeOnce     sync.Once
}

// Open opens or creates a B+ tree at path (or an in-memory 4 KiB page-backed B+ tree when path == "").
func Open(path string, opts Options) (*BPlusTree, error) {
	p, err := openPager(path, opts.Sync, opts.PageCacheSize)
	if err != nil {
		return nil, err
	}

	maxInternal := opts.MaxInternalKeys
	if maxInternal <= 0 || maxInternal > defaultMaxInternalKeys {
		maxInternal = defaultMaxInternalKeys
	}
	if maxInternal < 2 {
		maxInternal = 2
	}

	maxLeaf := opts.MaxLeafBytes
	if maxLeaf <= 0 || maxLeaf > defaultMaxLeafBytes {
		maxLeaf = defaultMaxLeafBytes
	}

	batchLimit := opts.BatchLimit
	if batchLimit <= 0 {
		batchLimit = defaultBatchLimit
	}

	t := &BPlusTree{
		pager:           p,
		maxInternalKeys: maxInternal,
		maxLeafBytes:    maxLeaf,
		batchInterval:   opts.BatchInterval,
		batchLimit:      batchLimit,
	}

	if t.batchInterval > 0 {
		t.stopBatch = make(chan struct{})
		t.batchDone = make(chan struct{})
		go t.runBatchCommitter()
	}

	return t, nil
}

func (t *BPlusTree) runBatchCommitter() {
	defer close(t.batchDone)
	ticker := time.NewTicker(t.batchInterval)
	defer ticker.Stop()

	for {
		select {
		case <-t.stopBatch:
			return
		case <-ticker.C:
			t.mu.Lock()
			if !t.pager.closed && t.pager.dirty {
				_ = t.pager.commit()
				t.pendingOps = 0
			}
			t.mu.Unlock()
		}
	}
}

// Stats returns diagnostic counters for the B+ tree (useful for monitoring and tests).
type Stats struct {
	TxID        uint64
	PageCount   uint64
	EntryCount  uint64
	FreePages   int
	CacheHits   uint64
	CacheMisses uint64
}

// Stats returns a snapshot of the B+ tree's storage and cache metrics.
func (t *BPlusTree) Stats() Stats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return Stats{
		TxID:        t.pager.meta.TxID,
		PageCount:   t.pager.meta.PageCount,
		EntryCount:  t.pager.meta.EntryCount,
		FreePages:   len(t.pager.freePool) + len(t.pager.pendingFree),
		CacheHits:   t.pager.cache.Hits(),
		CacheMisses: t.pager.cache.Misses(),
	}
}

// EntryCount returns the number of live key-value entries stored in the B+ tree.
func (t *BPlusTree) EntryCount() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.pager.meta.EntryCount
}

// ConsistentIndex returns the persisted WAL/Raft consistent index from the Meta Page.
func (t *BPlusTree) ConsistentIndex() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.pager.meta.ConsistentIndex
}

// SetConsistentIndex persists the WAL/Raft consistent index in the Meta Page.
func (t *BPlusTree) SetConsistentIndex(idx uint64) error {
	return t.Update(func(tx *Tx) error {
		tx.SetConsistentIndex(idx)
		return nil
	})
}

// CompactRev returns the persisted MVCC compaction revision from the Meta Page.
func (t *BPlusTree) CompactRev() int64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.pager.meta.CompactRev
}

// SetCompactRev persists the MVCC compaction revision in the Meta Page.
func (t *BPlusTree) SetCompactRev(rev int64) error {
	return t.Update(func(tx *Tx) error {
		tx.SetCompactRev(rev)
		return nil
	})
}

// Update executes fn within an atomic CoW write transaction.
// If fn returns an error, all uncommitted changes in this call are rolled back.
func (t *BPlusTree) Update(fn func(tx *Tx) error) error {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.pager.closed {
		return ErrClosed
	}

	snap := t.pager.snapshotState()
	if err := fn(&Tx{tree: t}); err != nil {
		t.pager.restoreState(snap)
		return err
	}

	if t.batchInterval > 0 {
		t.pendingOps++
		if t.pendingOps < t.batchLimit {
			return nil
		}
		t.pendingOps = 0
	}
	return t.pager.commit()
}

// ForceCommit flushes any buffered batch mutations immediately and flips the Meta Page.
func (t *BPlusTree) ForceCommit() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pager.closed {
		return ErrClosed
	}
	t.pendingOps = 0
	return t.pager.commit()
}

// Sync commits any pending batch and flushes the underlying database file to disk.
func (t *BPlusTree) Sync() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.pager.closed {
		return ErrClosed
	}
	if t.pager.dirty {
		t.pendingOps = 0
		if err := t.pager.commit(); err != nil {
			return err
		}
	}
	return t.pager.syncFile()
}

// Close stops the batch committer, flushes any pending batch, and closes the B+ tree file.
func (t *BPlusTree) Close() error {
	var closeErr error
	t.closeOnce.Do(func() {
		if t.stopBatch != nil {
			close(t.stopBatch)
			<-t.batchDone
		}
		t.mu.Lock()
		closeErr = t.pager.close()
		t.mu.Unlock()
	})
	return closeErr
}

// Get fetches the value associated with key in O(log N) page lookups.
func (t *BPlusTree) Get(key RevKey) ([]byte, bool, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if t.pager.closed {
		return nil, false, ErrClosed
	}
	if t.pager.meta.RootPageID == 0 {
		return nil, false, nil
	}

	leafID, _, err := t.findLeafLocked(key)
	if err != nil {
		return nil, false, err
	}
	leaf, err := t.readLeafLocked(leafID)
	if err != nil {
		return nil, false, err
	}

	idx, found := findLeafKey(leaf.entries, key)
	if !found {
		return nil, false, nil
	}
	val, err := t.readEntryValueLocked(leaf.entries[idx])
	if err != nil {
		return nil, false, err
	}
	return val, true, nil
}

type scanFrame struct {
	node     *internalNode
	childIdx int
}

// Scan walks entries in [startKey, endKey) in strictly ascending RevKey order using a cursor stack.
// If endKey.IsZero() is true, Scan continues through the end of the tree.
func (t *BPlusTree) Scan(startKey, endKey RevKey, fn func(key RevKey, val []byte) bool) error {
	t.mu.RLock()
	defer t.mu.RUnlock()

	if t.pager.closed {
		return ErrClosed
	}
	if t.pager.meta.RootPageID == 0 {
		return nil
	}

	curID := t.pager.meta.RootPageID
	var stack []scanFrame

	// Descend to the leaf that may contain startKey.
	for {
		buf, err := t.pager.readPage(curID)
		if err != nil {
			return err
		}
		if buf[0] == nodeTypeLeaf {
			break
		}
		in, err := decodeInternalPage(buf)
		if err != nil {
			return err
		}
		idx := sort.Search(len(in.keys), func(i int) bool {
			return startKey.Compare(in.keys[i]) < 0
		})
		stack = append(stack, scanFrame{node: in, childIdx: idx})
		curID = in.children[idx]
	}

	for {
		leaf, err := t.readLeafLocked(curID)
		if err != nil {
			return err
		}
		for _, e := range leaf.entries {
			if e.key.Compare(startKey) < 0 {
				continue
			}
			if !endKey.IsZero() && e.key.Compare(endKey) >= 0 {
				return nil
			}
			val, err := t.readEntryValueLocked(e)
			if err != nil {
				return err
			}
			if !fn(e.key, val) {
				return nil
			}
		}

		// Advance cursor stack to the next leaf.
		for len(stack) > 0 && stack[len(stack)-1].childIdx+1 >= len(stack[len(stack)-1].node.children) {
			stack = stack[:len(stack)-1]
		}
		if len(stack) == 0 {
			return nil
		}
		top := &stack[len(stack)-1]
		top.childIdx++
		curID = top.node.children[top.childIdx]

		for {
			buf, err := t.pager.readPage(curID)
			if err != nil {
				return err
			}
			if buf[0] == nodeTypeLeaf {
				break
			}
			in, err := decodeInternalPage(buf)
			if err != nil {
				return err
			}
			stack = append(stack, scanFrame{node: in, childIdx: 0})
			curID = in.children[0]
		}
	}
}

// Put inserts or overwrites key with value in a single CoW Update transaction.
func (t *BPlusTree) Put(key RevKey, value []byte) error {
	return t.Update(func(tx *Tx) error {
		return tx.Put(key, value)
	})
}

// Delete removes key in a single CoW Update transaction.
func (t *BPlusTree) Delete(key RevKey) (bool, error) {
	var deleted bool
	err := t.Update(func(tx *Tx) error {
		var derr error
		deleted, derr = tx.Delete(key)
		return derr
	})
	return deleted, err
}

// DeleteKeys removes a batch of keys in a single CoW Update transaction.
func (t *BPlusTree) DeleteKeys(keys []RevKey) (int, error) {
	count := 0
	err := t.Update(func(tx *Tx) error {
		for _, k := range keys {
			deleted, derr := tx.Delete(k)
			if derr != nil {
				return derr
			}
			if deleted {
				count++
			}
		}
		return nil
	})
	return count, err
}

func (t *BPlusTree) putLocked(key RevKey, value []byte) error {
	entry := t.buildLeafEntryLocked(key, value)

	if t.pager.meta.RootPageID == 0 {
		rootID := t.pager.allocPage()
		if err := t.stageLeafLocked(rootID, &leafNode{entries: []leafEntry{entry}}); err != nil {
			return err
		}
		t.pager.meta.RootPageID = rootID
		t.pager.meta.EntryCount = 1
		return nil
	}

	leafID, path, err := t.findLeafLocked(key)
	if err != nil {
		return err
	}
	leaf, err := t.readLeafLocked(leafID)
	if err != nil {
		return err
	}

	idx, found := findLeafKey(leaf.entries, key)
	if found {
		if leaf.entries[idx].overflow {
			if err := t.pager.freeOverflowChain(leaf.entries[idx].overflowPage); err != nil {
				return err
			}
		}
		leaf.entries[idx] = entry
	} else {
		leaf.entries = slices.Insert(leaf.entries, idx, entry)
		t.pager.meta.EntryCount++
	}

	if leaf.payloadSize() <= t.maxLeafBytes || len(leaf.entries) == 1 {
		newLeafID := t.pager.cowPageID(leafID)
		if err := t.stageLeafLocked(newLeafID, leaf); err != nil {
			return err
		}
		return t.cowUpdateAncestorsLocked(path, newLeafID)
	}

	// Split leaf into CoW left page and newly allocated right page.
	mid := len(leaf.entries) / 2
	leftID := t.pager.cowPageID(leafID)
	rightID := t.pager.allocPage()

	rightLeaf := &leafNode{
		entries: slices.Clone(leaf.entries[mid:]),
	}
	leaf.entries = slices.Clip(leaf.entries[:mid])

	if err := t.stageLeafLocked(leftID, leaf); err != nil {
		return err
	}
	if err := t.stageLeafLocked(rightID, rightLeaf); err != nil {
		return err
	}

	// Copy rightLeaf's first key up into parent internal nodes, CoW-updating every ancestor.
	leftChildID := leftID
	rightChildID := rightID
	sepKey := rightLeaf.entries[0].key
	hasSplit := true

	for i := len(path) - 1; i >= 0; i-- {
		step := path[i]
		parent, err := t.readInternalLocked(step.pageID)
		if err != nil {
			return err
		}

		parent.children[step.childIdx] = leftChildID
		if hasSplit {
			parent.keys = slices.Insert(parent.keys, step.childIdx, sepKey)
			parent.children = slices.Insert(parent.children, step.childIdx+1, rightChildID)
		}

		if len(parent.keys) <= t.maxInternalKeys {
			newParentID := t.pager.cowPageID(step.pageID)
			if err := t.stageInternalLocked(newParentID, parent); err != nil {
				return err
			}
			leftChildID = newParentID
			hasSplit = false
			continue
		}

		// Split internal node and push middle key up.
		midIdx := len(parent.keys) / 2
		promoted := parent.keys[midIdx]

		newLeftParentID := t.pager.cowPageID(step.pageID)
		newRightParentID := t.pager.allocPage()

		rightInternal := &internalNode{
			keys:     slices.Clone(parent.keys[midIdx+1:]),
			children: slices.Clone(parent.children[midIdx+1:]),
		}
		parent.keys = slices.Clip(parent.keys[:midIdx])
		parent.children = slices.Clip(parent.children[:midIdx+1])

		if err := t.stageInternalLocked(newLeftParentID, parent); err != nil {
			return err
		}
		if err := t.stageInternalLocked(newRightParentID, rightInternal); err != nil {
			return err
		}

		leftChildID = newLeftParentID
		rightChildID = newRightParentID
		sepKey = promoted
		hasSplit = true
	}

	if hasSplit {
		newRootID := t.pager.allocPage()
		newRoot := &internalNode{
			keys:     []RevKey{sepKey},
			children: []uint64{leftChildID, rightChildID},
		}
		if err := t.stageInternalLocked(newRootID, newRoot); err != nil {
			return err
		}
		t.pager.meta.RootPageID = newRootID
		return nil
	}

	t.pager.meta.RootPageID = leftChildID
	return nil
}

func (t *BPlusTree) deleteLocked(key RevKey) (bool, error) {
	if t.pager.meta.RootPageID == 0 {
		return false, nil
	}

	leafID, path, err := t.findLeafLocked(key)
	if err != nil {
		return false, err
	}
	leaf, err := t.readLeafLocked(leafID)
	if err != nil {
		return false, err
	}

	idx, found := findLeafKey(leaf.entries, key)
	if !found {
		return false, nil
	}

	if leaf.entries[idx].overflow {
		if err := t.pager.freeOverflowChain(leaf.entries[idx].overflowPage); err != nil {
			return false, err
		}
	}
	leaf.entries = slices.Delete(leaf.entries, idx, idx+1)
	if t.pager.meta.EntryCount > 0 {
		t.pager.meta.EntryCount--
	}

	if len(leaf.entries) > 0 {
		newLeafID := t.pager.cowPageID(leafID)
		if err := t.stageLeafLocked(newLeafID, leaf); err != nil {
			return false, err
		}
		return true, t.cowUpdateAncestorsLocked(path, newLeafID)
	}

	// Leaf became empty: free it and prune from ancestors.
	t.pager.freePage(leafID)
	if len(path) == 0 {
		t.pager.meta.RootPageID = 0
		return true, nil
	}

	for i := len(path) - 1; i >= 0; i-- {
		step := path[i]
		parent, err := t.readInternalLocked(step.pageID)
		if err != nil {
			return false, err
		}

		if len(parent.children) <= 1 {
			t.pager.freePage(step.pageID)
			if i == 0 {
				t.pager.meta.RootPageID = 0
				return true, nil
			}
			continue
		}

		if step.childIdx == 0 {
			parent.children = slices.Delete(parent.children, 0, 1)
			parent.keys = slices.Delete(parent.keys, 0, 1)
		} else {
			parent.children = slices.Delete(parent.children, step.childIdx, step.childIdx+1)
			parent.keys = slices.Delete(parent.keys, step.childIdx-1, step.childIdx)
		}

		if i == 0 && len(parent.keys) == 0 {
			t.pager.freePage(step.pageID)
			t.pager.meta.RootPageID = parent.children[0]
			return true, nil
		}

		newParentID := t.pager.cowPageID(step.pageID)
		if err := t.stageInternalLocked(newParentID, parent); err != nil {
			return false, err
		}
		return true, t.cowUpdateAncestorsLocked(path[:i], newParentID)
	}

	t.pager.meta.RootPageID = 0
	return true, nil
}

// cowUpdateAncestorsLocked CoW-updates every ancestor along path to point to newChildID,
// updating meta.RootPageID at the top.
func (t *BPlusTree) cowUpdateAncestorsLocked(path []pathStep, newChildID uint64) error {
	childID := newChildID
	for i := len(path) - 1; i >= 0; i-- {
		step := path[i]
		parent, err := t.readInternalLocked(step.pageID)
		if err != nil {
			return err
		}
		parent.children[step.childIdx] = childID
		newParentID := t.pager.cowPageID(step.pageID)
		if err := t.stageInternalLocked(newParentID, parent); err != nil {
			return err
		}
		childID = newParentID
	}
	t.pager.meta.RootPageID = childID
	return nil
}

func (t *BPlusTree) findLeafLocked(key RevKey) (uint64, []pathStep, error) {
	curID := t.pager.meta.RootPageID
	var path []pathStep

	for {
		buf, err := t.pager.readPage(curID)
		if err != nil {
			return 0, nil, err
		}
		switch buf[0] {
		case nodeTypeLeaf:
			return curID, path, nil
		case nodeTypeInternal:
			in, err := decodeInternalPage(buf)
			if err != nil {
				return 0, nil, err
			}
			idx := sort.Search(len(in.keys), func(i int) bool {
				return key.Compare(in.keys[i]) < 0
			})
			path = append(path, pathStep{pageID: curID, childIdx: idx})
			curID = in.children[idx]
		default:
			return 0, nil, fmt.Errorf("%w: unknown node type %d on page %d", ErrCorruptPage, buf[0], curID)
		}
	}
}

func (t *BPlusTree) buildLeafEntryLocked(key RevKey, value []byte) leafEntry {
	if len(value) <= maxInlineValueBytes {
		return leafEntry{
			key:       key,
			valLen:    uint32(len(value)),
			overflow:  false,
			inlineVal: slices.Clone(value),
		}
	}

	firstPage := t.pager.writeOverflow(value)
	return leafEntry{
		key:          key,
		valLen:       uint32(len(value)),
		overflow:     true,
		overflowPage: firstPage,
	}
}

func (t *BPlusTree) readEntryValueLocked(e leafEntry) ([]byte, error) {
	if !e.overflow {
		return slices.Clone(e.inlineVal), nil
	}
	return t.pager.readOverflow(e.overflowPage, int(e.valLen))
}

func (t *BPlusTree) readLeafLocked(id uint64) (*leafNode, error) {
	buf, err := t.pager.readPage(id)
	if err != nil {
		return nil, err
	}
	return decodeLeafPage(buf)
}

func (t *BPlusTree) stageLeafLocked(id uint64, n *leafNode) error {
	buf, err := encodeLeafPage(n)
	if err != nil {
		return err
	}
	t.pager.stagePage(id, buf)
	return nil
}

func (t *BPlusTree) readInternalLocked(id uint64) (*internalNode, error) {
	buf, err := t.pager.readPage(id)
	if err != nil {
		return nil, err
	}
	return decodeInternalPage(buf)
}

func (t *BPlusTree) stageInternalLocked(id uint64, n *internalNode) error {
	buf, err := encodeInternalPage(n)
	if err != nil {
		return err
	}
	t.pager.stagePage(id, buf)
	return nil
}

func findLeafKey(entries []leafEntry, key RevKey) (int, bool) {
	i := sort.Search(len(entries), func(idx int) bool {
		return entries[idx].key.Compare(key) >= 0
	})
	if i < len(entries) && entries[i].key.Compare(key) == 0 {
		return i, true
	}
	return i, false
}

func encodeInternalPage(n *internalNode) ([]byte, error) {
	if len(n.children) != len(n.keys)+1 {
		return nil, fmt.Errorf("%w: internal node children(%d) != keys(%d)+1", ErrCorruptPage, len(n.children), len(n.keys))
	}
	need := nodeHeaderSize + 8 + len(n.keys)*(16+8)
	if need > PageSize {
		return nil, fmt.Errorf("%w: internal node size %d exceeds page size %d", ErrCorruptPage, need, PageSize)
	}

	buf := make([]byte, PageSize)
	buf[0] = nodeTypeInternal
	binary.LittleEndian.PutUint16(buf[2:4], uint16(len(n.keys)))

	off := nodeHeaderSize
	binary.LittleEndian.PutUint64(buf[off:off+8], n.children[0])
	off += 8
	for i, k := range n.keys {
		k.Encode(buf[off : off+16])
		off += 16
		binary.LittleEndian.PutUint64(buf[off:off+8], n.children[i+1])
		off += 8
	}
	return buf, nil
}

func decodeInternalPage(buf []byte) (*internalNode, error) {
	if buf[0] != nodeTypeInternal {
		return nil, fmt.Errorf("%w: expected internal node, got type %d", ErrCorruptPage, buf[0])
	}
	numKeys := int(binary.LittleEndian.Uint16(buf[2:4]))
	need := nodeHeaderSize + 8 + numKeys*(16+8)
	if need > PageSize {
		return nil, fmt.Errorf("%w: internal numKeys %d out of range", ErrCorruptPage, numKeys)
	}

	keys := make([]RevKey, numKeys)
	children := make([]uint64, numKeys+1)

	off := nodeHeaderSize
	children[0] = binary.LittleEndian.Uint64(buf[off : off+8])
	off += 8
	for i := range numKeys {
		keys[i] = DecodeRevKey(buf[off : off+16])
		off += 16
		children[i+1] = binary.LittleEndian.Uint64(buf[off : off+8])
		off += 8
	}
	return &internalNode{keys: keys, children: children}, nil
}

func encodeLeafPage(n *leafNode) ([]byte, error) {
	if nodeHeaderSize+n.payloadSize() > PageSize {
		return nil, fmt.Errorf("%w: leaf payload %d exceeds page size", ErrCorruptPage, n.payloadSize())
	}

	buf := make([]byte, PageSize)
	buf[0] = nodeTypeLeaf
	binary.LittleEndian.PutUint16(buf[2:4], uint16(len(n.entries)))

	off := nodeHeaderSize
	for _, e := range n.entries {
		e.key.Encode(buf[off : off+16])
		binary.LittleEndian.PutUint32(buf[off+16:off+20], e.valLen)
		if e.overflow {
			buf[off+20] = 1
			binary.LittleEndian.PutUint64(buf[off+21:off+29], e.overflowPage)
			off += 29
		} else {
			buf[off+20] = 0
			copy(buf[off+21:off+21+len(e.inlineVal)], e.inlineVal)
			off += 21 + len(e.inlineVal)
		}
	}
	return buf, nil
}

func decodeLeafPage(buf []byte) (*leafNode, error) {
	if buf[0] != nodeTypeLeaf {
		return nil, fmt.Errorf("%w: expected leaf node, got type %d", ErrCorruptPage, buf[0])
	}
	numKeys := int(binary.LittleEndian.Uint16(buf[2:4]))

	entries := make([]leafEntry, numKeys)
	off := nodeHeaderSize
	for i := range numKeys {
		if off+leafRecordHeaderSize > PageSize {
			return nil, fmt.Errorf("%w: truncated leaf entry %d", ErrCorruptPage, i)
		}
		key := DecodeRevKey(buf[off : off+16])
		valLen := binary.LittleEndian.Uint32(buf[off+16 : off+20])
		flag := buf[off+20]
		off += leafRecordHeaderSize

		if flag == 1 {
			if off+8 > PageSize {
				return nil, fmt.Errorf("%w: truncated overflow pointer", ErrCorruptPage)
			}
			overflowPage := binary.LittleEndian.Uint64(buf[off : off+8])
			off += 8
			entries[i] = leafEntry{
				key:          key,
				valLen:       valLen,
				overflow:     true,
				overflowPage: overflowPage,
			}
		} else {
			if off+int(valLen) > PageSize {
				return nil, fmt.Errorf("%w: truncated inline value", ErrCorruptPage)
			}
			val := slices.Clone(buf[off : off+int(valLen)])
			off += int(valLen)
			entries[i] = leafEntry{
				key:       key,
				valLen:    valLen,
				overflow:  false,
				inlineVal: val,
			}
		}
	}
	return &leafNode{entries: entries}, nil
}
