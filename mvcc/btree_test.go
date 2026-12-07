package mvcc

import (
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

type testItem struct {
	k string
	v int
}

func verifyBTreeInvariants(t *testing.T, tree *bTree[testItem]) {
	t.Helper()
	if tree.root == nil {
		if tree.Len() != 0 {
			t.Fatalf("empty root but Len=%d", tree.Len())
		}
		return
	}

	leafDepth := -1
	count := 0
	var prev *testItem

	var walk func(n *bTreeNode[testItem], depth int, isRoot bool)
	walk = func(n *bTreeNode[testItem], depth int, isRoot bool) {
		if len(n.items) > tree.maxItems {
			t.Fatalf("node has %d items > maxItems %d", len(n.items), tree.maxItems)
		}
		if !isRoot && len(n.items) < tree.minItems {
			t.Fatalf("non-root node has %d items < minItems %d", len(n.items), tree.minItems)
		}
		if isRoot && len(n.items) == 0 {
			t.Fatalf("non-nil root has 0 items")
		}
		if len(n.children) == 0 {
			if leafDepth == -1 {
				leafDepth = depth
			} else if leafDepth != depth {
				t.Fatalf("unbalanced leaf depths: %d vs %d", leafDepth, depth)
			}
		} else if len(n.children) != len(n.items)+1 {
			t.Fatalf("internal node has %d children for %d items", len(n.children), len(n.items))
		}

		for i := range len(n.items) {
			if len(n.children) > 0 {
				walk(n.children[i], depth+1, false)
			}
			cur := n.items[i]
			if prev != nil && !tree.less(*prev, cur) {
				t.Fatalf("items out of order: %v then %v", *prev, cur)
			}
			prevCopy := cur
			prev = &prevCopy
			count++
		}
		if len(n.children) > 0 {
			walk(n.children[len(n.items)], depth+1, false)
		}
	}

	walk(tree.root, 0, true)
	if count != tree.Len() {
		t.Fatalf("walked %d items, tree.Len()=%d", count, tree.Len())
	}
}

func TestBTreeCRUDAndRange(t *testing.T) {
	for _, degree := range []int{2, 3, defaultBTreeDegree} {
		tree := newBTree(degree, func(a, b testItem) bool { return a.k < b.k })

		const n = 120
		for i := range n {
			key := fmt.Sprintf("k-%03d", i)
			if _, replaced := tree.ReplaceOrInsert(testItem{k: key, v: i}); replaced {
				t.Fatalf("unexpected replace on initial insert %s", key)
			}
		}
		// Insert descending overwrites
		for i := n - 1; i >= 0; i-- {
			key := fmt.Sprintf("k-%03d", i)
			prev, replaced := tree.ReplaceOrInsert(testItem{k: key, v: i * 10})
			if !replaced || prev.v != i {
				t.Fatalf("overwrite %s = (%+v, %v), want v=%d", key, prev, replaced, i)
			}
		}
		verifyBTreeInvariants(t, tree)

		for i := range n {
			got, ok := tree.Get(testItem{k: fmt.Sprintf("k-%03d", i)})
			if !ok || got.v != i*10 {
				t.Fatalf("Get(%d) = (%+v, %v)", i, got, ok)
			}
		}

		var rangeKeys []string
		tree.AscendGreaterOrEqual(testItem{k: "k-045"}, func(item testItem) bool {
			if item.k >= "k-055" {
				return false
			}
			rangeKeys = append(rangeKeys, item.k)
			return true
		})
		if len(rangeKeys) != 10 || rangeKeys[0] != "k-045" || rangeKeys[9] != "k-054" {
			t.Fatalf("AscendGreaterOrEqual degree=%d got %v", degree, rangeKeys)
		}

		// Delete all items
		for i := range n {
			key := fmt.Sprintf("k-%03d", i)
			del, ok := tree.Delete(testItem{k: key})
			if !ok || del.v != i*10 {
				t.Fatalf("Delete(%s) = (%+v, %v)", key, del, ok)
			}
			if i%17 == 0 {
				verifyBTreeInvariants(t, tree)
			}
		}
		verifyBTreeInvariants(t, tree)
		if tree.Len() != 0 {
			t.Fatalf("expected empty tree after deleting all items, got Len=%d", tree.Len())
		}
	}
}

func TestBTreeRandomizedAgainstMap(t *testing.T) {
	for _, degree := range []int{2, 3, defaultBTreeDegree} {
		rng := rand.New(rand.NewSource(42 + int64(degree)))
		tree := newBTree(degree, func(a, b testItem) bool { return a.k < b.k })
		ref := make(map[string]int)

		for step := range 2000 {
			key := fmt.Sprintf("key-%03d", rng.Intn(180))
			switch rng.Intn(4) {
			case 0, 1: // insert / overwrite
				val := rng.Intn(100000)
				oldRef, hadRef := ref[key]
				prev, replaced := tree.ReplaceOrInsert(testItem{k: key, v: val})
				if replaced != hadRef || (hadRef && prev.v != oldRef) {
					t.Fatalf("degree=%d step=%d insert mismatch: replaced=%v had=%v prev=%+v old=%d", degree, step, replaced, hadRef, prev, oldRef)
				}
				ref[key] = val

			case 2: // delete
				oldRef, hadRef := ref[key]
				del, ok := tree.Delete(testItem{k: key})
				if ok != hadRef || (hadRef && del.v != oldRef) {
					t.Fatalf("degree=%d step=%d delete mismatch: ok=%v had=%v del=%+v old=%d", degree, step, ok, hadRef, del, oldRef)
				}
				delete(ref, key)

			case 3: // get + range
				valRef, hadRef := ref[key]
				got, ok := tree.Get(testItem{k: key})
				if ok != hadRef || (hadRef && got.v != valRef) {
					t.Fatalf("degree=%d step=%d get mismatch: ok=%v had=%v got=%+v ref=%d", degree, step, ok, hadRef, got, valRef)
				}

				pivot := fmt.Sprintf("key-%03d", rng.Intn(180))
				var gotRange []string
				tree.AscendGreaterOrEqual(testItem{k: pivot}, func(item testItem) bool {
					gotRange = append(gotRange, item.k)
					return len(gotRange) < 15
				})
				var wantRange []string
				for k := range ref {
					if k >= pivot {
						wantRange = append(wantRange, k)
					}
				}
				slices.Sort(wantRange)
				if len(wantRange) > 15 {
					wantRange = wantRange[:15]
				}
				if !slices.Equal(gotRange, wantRange) {
					t.Fatalf("degree=%d step=%d range(%q) = %v, want %v", degree, step, pivot, gotRange, wantRange)
				}
			}

			if step%200 == 0 {
				verifyBTreeInvariants(t, tree)
			}
		}

		verifyBTreeInvariants(t, tree)
		if tree.Len() != len(ref) {
			t.Fatalf("degree=%d final Len=%d != map len=%d", degree, tree.Len(), len(ref))
		}
	}
}
