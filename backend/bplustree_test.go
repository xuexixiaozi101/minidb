package backend

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func verifyBPlusInvariants(t *testing.T, tree *BPlusTree) {
	t.Helper()
	tree.mu.RLock()
	defer tree.mu.RUnlock()

	if tree.pager.meta.RootPageID == 0 {
		if tree.pager.meta.EntryCount != 0 {
			t.Fatalf("empty root but EntryCount=%d", tree.pager.meta.EntryCount)
		}
		return
	}

	leafDepth := -1
	var leafKeys []RevKey

	var walk func(pageID uint64, depth int, minKey, maxKey *RevKey)
	walk = func(pageID uint64, depth int, minKey, maxKey *RevKey) {
		buf, err := tree.pager.readPage(pageID)
		if err != nil {
			t.Fatalf("readPage(%d): %v", pageID, err)
		}
		switch buf[0] {
		case nodeTypeLeaf:
			if leafDepth == -1 {
				leafDepth = depth
			} else if leafDepth != depth {
				t.Fatalf("unbalanced leaf depth: %d vs %d", leafDepth, depth)
			}
			leaf, err := decodeLeafPage(buf)
			if err != nil {
				t.Fatalf("decodeLeafPage(%d): %v", pageID, err)
			}
			if len(leaf.entries) == 0 {
				t.Fatalf("empty leaf page %d still linked in tree", pageID)
			}
			for i, e := range leaf.entries {
				if i > 0 && leaf.entries[i-1].key.Compare(e.key) >= 0 {
					t.Fatalf("leaf %d keys out of order: %+v >= %+v", pageID, leaf.entries[i-1].key, e.key)
				}
				if minKey != nil && e.key.Compare(*minKey) < 0 {
					t.Fatalf("leaf %d key %+v < minKey %+v", pageID, e.key, *minKey)
				}
				if maxKey != nil && e.key.Compare(*maxKey) >= 0 {
					t.Fatalf("leaf %d key %+v >= maxKey %+v", pageID, e.key, *maxKey)
				}
				leafKeys = append(leafKeys, e.key)
			}
		case nodeTypeInternal:
			in, err := decodeInternalPage(buf)
			if err != nil {
				t.Fatalf("decodeInternalPage(%d): %v", pageID, err)
			}
			if len(in.keys) > tree.maxInternalKeys {
				t.Fatalf("internal page %d has %d keys > max %d", pageID, len(in.keys), tree.maxInternalKeys)
			}
			for i := 1; i < len(in.keys); i++ {
				if in.keys[i-1].Compare(in.keys[i]) >= 0 {
					t.Fatalf("internal page %d keys out of order", pageID)
				}
			}
			for i, childID := range in.children {
				cMin := minKey
				cMax := maxKey
				if i > 0 {
					k := in.keys[i-1]
					cMin = &k
				}
				if i < len(in.keys) {
					k := in.keys[i]
					cMax = &k
				}
				walk(childID, depth+1, cMin, cMax)
			}
		default:
			t.Fatalf("unknown node type %d on page %d", buf[0], pageID)
		}
	}

	walk(tree.pager.meta.RootPageID, 0, nil, nil)

	if uint64(len(leafKeys)) != tree.pager.meta.EntryCount {
		t.Fatalf("walked %d leaf entries, meta.EntryCount=%d", len(leafKeys), tree.pager.meta.EntryCount)
	}
	for i := 1; i < len(leafKeys); i++ {
		if leafKeys[i-1].Compare(leafKeys[i]) >= 0 {
			t.Fatalf("global leaf keys out of order at %d: %+v >= %+v", i, leafKeys[i-1], leafKeys[i])
		}
	}
}

func TestBPlusTreeCRUDAndRange(t *testing.T) {
	tree, err := Open("", Options{MaxInternalKeys: 4, MaxLeafBytes: 256})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer tree.Close()

	const n = 120
	for i := range n {
		k := RevKey{Main: uint64(i + 1), Sub: uint64(i % 3)}
		if err := tree.Put(k, []byte(fmt.Sprintf("val-%03d", i))); err != nil {
			t.Fatalf("Put %+v: %v", k, err)
		}
	}
	verifyBPlusInvariants(t, tree)

	for i := range n {
		k := RevKey{Main: uint64(i + 1), Sub: uint64(i % 3)}
		if err := tree.Put(k, []byte(fmt.Sprintf("v2-%03d", i))); err != nil {
			t.Fatalf("overwrite %+v: %v", k, err)
		}
	}
	verifyBPlusInvariants(t, tree)

	var scanned []uint64
	err = tree.Scan(RevKey{Main: 30}, RevKey{Main: 45}, func(key RevKey, val []byte) bool {
		scanned = append(scanned, key.Main)
		return true
	})
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(scanned) != 15 || scanned[0] != 30 || scanned[14] != 44 {
		t.Fatalf("Scan [30,45) got %v", scanned)
	}

	for i := range n {
		k := RevKey{Main: uint64(i + 1), Sub: uint64(i % 3)}
		ok, err := tree.Delete(k)
		if err != nil || !ok {
			t.Fatalf("Delete(%+v) = (%v, %v)", k, ok, err)
		}
		if i%19 == 0 {
			verifyBPlusInvariants(t, tree)
		}
	}
	verifyBPlusInvariants(t, tree)
	if tree.EntryCount() != 0 {
		t.Fatalf("expected EntryCount=0, got %d", tree.EntryCount())
	}
}

func TestBPlusTreeLargeOverflowValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "overflow.db")
	tree, err := Open(path, Options{Sync: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	val2K := bytes.Repeat([]byte("A"), 2048)
	val12K := bytes.Repeat([]byte("B"), 12*1024+137)

	k1 := RevKey{Main: 2, Sub: 0}
	k2 := RevKey{Main: 3, Sub: 0}
	if err := tree.Put(k1, val2K); err != nil {
		t.Fatalf("Put 2K: %v", err)
	}
	if err := tree.Put(k2, val12K); err != nil {
		t.Fatalf("Put 12K: %v", err)
	}
	if err := tree.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	tree2, err := Open(path, Options{Sync: true})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer tree2.Close()

	got1, ok1, err := tree2.Get(k1)
	if err != nil || !ok1 || !bytes.Equal(got1, val2K) {
		t.Fatalf("Get 2K mismatch: ok=%v err=%v len=%d", ok1, err, len(got1))
	}
	got2, ok2, err := tree2.Get(k2)
	if err != nil || !ok2 || !bytes.Equal(got2, val12K) {
		t.Fatalf("Get 12K mismatch: ok=%v err=%v len=%d", ok2, err, len(got2))
	}
}

func TestBPlusTreePersistenceReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mvcc.db")
	tree, err := Open(path, Options{Sync: true, MaxInternalKeys: 4, MaxLeafBytes: 256})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	for i := 1; i <= 40; i++ {
		if err := tree.Put(RevKey{Main: uint64(i)}, []byte(fmt.Sprintf("record-%d", i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if err := tree.SetConsistentIndex(99); err != nil {
		t.Fatalf("SetConsistentIndex: %v", err)
	}
	if err := tree.SetCompactRev(15); err != nil {
		t.Fatalf("SetCompactRev: %v", err)
	}
	if err := tree.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(path, Options{Sync: true, MaxInternalKeys: 4, MaxLeafBytes: 256})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer reopened.Close()

	verifyBPlusInvariants(t, reopened)
	if reopened.EntryCount() != 40 || reopened.ConsistentIndex() != 99 || reopened.CompactRev() != 15 {
		t.Fatalf("reopened meta = (entries=%d, ci=%d, compact=%d)", reopened.EntryCount(), reopened.ConsistentIndex(), reopened.CompactRev())
	}

	val, ok, err := reopened.Get(RevKey{Main: 27})
	if err != nil || !ok || string(val) != "record-27" {
		t.Fatalf("Get(27) = (%q, %v, %v)", string(val), ok, err)
	}
}

func TestBPlusTreeDualMetaCrashRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "crash.db")
	tree, err := Open(path, Options{Sync: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Tx 1 -> writes Meta slot 0; Tx 2 -> writes Meta slot 1.
	if err := tree.Put(RevKey{Main: 1}, []byte("committed-v1")); err != nil {
		t.Fatalf("Put 1: %v", err)
	}
	txAfterFirst := tree.Stats().TxID

	if err := tree.Put(RevKey{Main: 2}, []byte("committed-v2")); err != nil {
		t.Fatalf("Put 2: %v", err)
	}
	latestTx := tree.Stats().TxID
	if latestTx != txAfterFirst+1 {
		t.Fatalf("expected TxID to advance by 1: %d -> %d", txAfterFirst, latestTx)
	}
	if err := tree.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate a torn/corrupted write on the newest Meta Page slot (latestTx % 2).
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	badMeta := bytes.Repeat([]byte{0xde}, PageSize)
	if _, err := f.WriteAt(badMeta, int64(latestTx%2)*PageSize); err != nil {
		_ = f.Close()
		t.Fatalf("corrupt meta page: %v", err)
	}
	_ = f.Close()

	// Reopening must fall back cleanly to the previous intact Meta Page (txAfterFirst).
	recovered, err := Open(path, Options{Sync: true})
	if err != nil {
		t.Fatalf("Reopen after corrupt meta failed: %v", err)
	}
	defer recovered.Close()

	verifyBPlusInvariants(t, recovered)
	if recovered.Stats().TxID != txAfterFirst {
		t.Fatalf("recovered TxID = %d, want %d", recovered.Stats().TxID, txAfterFirst)
	}
	if val, ok, err := recovered.Get(RevKey{Main: 1}); err != nil || !ok || string(val) != "committed-v1" {
		t.Fatalf("Get(1) after crash recovery = (%q, %v, %v), want committed-v1", string(val), ok, err)
	}
	if _, ok, err := recovered.Get(RevKey{Main: 2}); err != nil || ok {
		t.Fatalf("expected key 2 from corrupted tx to be absent, got ok=%v err=%v", ok, err)
	}
}

func TestBPlusTreeFreelistRecycling(t *testing.T) {
	path := filepath.Join(t.TempDir(), "recycle.db")
	tree, err := Open(path, Options{Sync: false, MaxInternalKeys: 4, MaxLeafBytes: 256})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer tree.Close()

	big := bytes.Repeat([]byte("X"), 5000)

	// Round 1: write 60 entries (mix of inline + overflow) then delete all of them.
	for i := 1; i <= 60; i++ {
		val := []byte(fmt.Sprintf("val-%d", i))
		if i%10 == 0 {
			val = big
		}
		if err := tree.Put(RevKey{Main: uint64(i)}, val); err != nil {
			t.Fatalf("round 1 Put %d: %v", i, err)
		}
	}
	for i := 1; i <= 60; i++ {
		if _, err := tree.Delete(RevKey{Main: uint64(i)}); err != nil {
			t.Fatalf("round 1 Delete %d: %v", i, err)
		}
	}

	statsAfterDelete := tree.Stats()
	if statsAfterDelete.FreePages == 0 {
		t.Fatalf("expected non-zero FreePages after deleting all entries, got %+v", statsAfterDelete)
	}
	pagesBeforeRound2 := statsAfterDelete.PageCount

	// Round 2: write another 60 entries; Freelist must recycle pages instead of growing the file.
	for i := 101; i <= 160; i++ {
		val := []byte(fmt.Sprintf("val-%d", i))
		if i%10 == 0 {
			val = big
		}
		if err := tree.Put(RevKey{Main: uint64(i)}, val); err != nil {
			t.Fatalf("round 2 Put %d: %v", i, err)
		}
	}
	verifyBPlusInvariants(t, tree)

	statsAfterRound2 := tree.Stats()
	if statsAfterRound2.PageCount > pagesBeforeRound2+4 {
		t.Fatalf("expected Freelist to recycle pages: before=%d after=%d (free=%d)",
			pagesBeforeRound2, statsAfterRound2.PageCount, statsAfterRound2.FreePages)
	}
}

func TestBPlusTreeLRUCacheAndBatchCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.db")
	tree, err := Open(path, Options{
		Sync:          true,
		PageCacheSize: 64,
		BatchInterval: 30 * time.Millisecond,
		BatchLimit:    1000,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Rollback check inside Update: failed callback must not pollute state.
	sentinelErr := errors.New("abort tx")
	if err := tree.Update(func(tx *Tx) error {
		if err := tx.Put(RevKey{Main: 999}, []byte("should-rollback")); err != nil {
			return err
		}
		return sentinelErr
	}); !errors.Is(err, sentinelErr) {
		t.Fatalf("Update rollback err = %v, want sentinelErr", err)
	}
	if _, ok, err := tree.Get(RevKey{Main: 999}); err != nil || ok {
		t.Fatalf("rolled-back key should not exist: ok=%v err=%v", ok, err)
	}

	// 50 rapid writes should be grouped into far fewer than 50 commits.
	startTx := tree.Stats().TxID
	for i := 1; i <= 50; i++ {
		if err := tree.Put(RevKey{Main: uint64(i)}, []byte(fmt.Sprintf("batch-%d", i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if err := tree.ForceCommit(); err != nil {
		t.Fatalf("ForceCommit: %v", err)
	}

	txDelta := tree.Stats().TxID - startTx
	if txDelta >= 50 {
		t.Fatalf("expected batch commit to coalesce 50 puts into fewer commits, got txDelta=%d", txDelta)
	}

	// Read repeatedly to verify LRU page cache hits.
	for range 5 {
		val, ok, err := tree.Get(RevKey{Main: 25})
		if err != nil || !ok || string(val) != "batch-25" {
			t.Fatalf("Get(25) = (%q, %v, %v)", string(val), ok, err)
		}
	}
	if hits := tree.Stats().CacheHits; hits == 0 {
		t.Fatalf("expected LRU page cache hits > 0, got %d", hits)
	}

	if err := tree.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := Open(path, Options{Sync: true})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer reopened.Close()
	if reopened.EntryCount() != 50 {
		t.Fatalf("reopened EntryCount = %d, want 50", reopened.EntryCount())
	}
}

func TestBPlusTreeRandomizedAgainstMap(t *testing.T) {
	tree, err := Open("", Options{MaxInternalKeys: 4, MaxLeafBytes: 256})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer tree.Close()

	rng := rand.New(rand.NewSource(2026))
	ref := make(map[RevKey]string)

	for step := range 1500 {
		k := RevKey{Main: uint64(rng.Intn(160) + 1), Sub: uint64(rng.Intn(3))}
		switch rng.Intn(4) {
		case 0, 1:
			v := fmt.Sprintf("v-%d-%d", step, rng.Intn(1000))
			if err := tree.Put(k, []byte(v)); err != nil {
				t.Fatalf("step %d Put: %v", step, err)
			}
			ref[k] = v
		case 2:
			_, had := ref[k]
			deleted, err := tree.Delete(k)
			if err != nil || deleted != had {
				t.Fatalf("step %d Delete(%+v) = (%v, %v), want %v", step, k, deleted, err, had)
			}
			delete(ref, k)
		case 3:
			wantVal, had := ref[k]
			gotVal, ok, err := tree.Get(k)
			if err != nil || ok != had || (had && string(gotVal) != wantVal) {
				t.Fatalf("step %d Get(%+v) = (%q, %v, %v), want (%q, %v)", step, k, string(gotVal), ok, err, wantVal, had)
			}

			start := RevKey{Main: uint64(rng.Intn(160) + 1)}
			end := RevKey{Main: start.Main + 20}
			var gotKeys []RevKey
			if err := tree.Scan(start, end, func(rk RevKey, _ []byte) bool {
				gotKeys = append(gotKeys, rk)
				return true
			}); err != nil {
				t.Fatalf("step %d Scan: %v", step, err)
			}
			var wantKeys []RevKey
			for rk := range ref {
				if rk.Compare(start) >= 0 && rk.Compare(end) < 0 {
					wantKeys = append(wantKeys, rk)
				}
			}
			slices.SortFunc(wantKeys, func(a, b RevKey) int { return a.Compare(b) })
			if !slices.Equal(gotKeys, wantKeys) {
				t.Fatalf("step %d Scan mismatch: got %d keys, want %d", step, len(gotKeys), len(wantKeys))
			}
		}

		if step%150 == 0 {
			verifyBPlusInvariants(t, tree)
		}
	}

	verifyBPlusInvariants(t, tree)
	if int(tree.EntryCount()) != len(ref) {
		t.Fatalf("final EntryCount=%d != map len=%d", tree.EntryCount(), len(ref))
	}
}
