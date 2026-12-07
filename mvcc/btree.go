package mvcc

import (
	"slices"
	"sort"
)

const defaultBTreeDegree = 32

type bTreeNode[T any] struct {
	items    []T
	children []*bTreeNode[T]
}

// bTree is a generic in-memory B-tree modeled after google/btree used by etcd's treeIndex.
type bTree[T any] struct {
	degree   int
	maxItems int
	minItems int
	length   int
	root     *bTreeNode[T]
	less     func(a, b T) bool
}

func newBTree[T any](degree int, less func(a, b T) bool) *bTree[T] {
	if degree < 2 {
		degree = defaultBTreeDegree
	}
	return &bTree[T]{
		degree:   degree,
		maxItems: 2*degree - 1,
		minItems: degree - 1,
		less:     less,
	}
}

func (t *bTree[T]) Len() int {
	return t.length
}

func (t *bTree[T]) Get(key T) (T, bool) {
	n := t.root
	for n != nil {
		i, found := n.find(key, t.less)
		if found {
			return n.items[i], true
		}
		if len(n.children) == 0 {
			break
		}
		n = n.children[i]
	}
	var zero T
	return zero, false
}

func (t *bTree[T]) ReplaceOrInsert(item T) (T, bool) {
	if t.root == nil {
		t.root = &bTreeNode[T]{items: []T{item}}
		t.length = 1
		var zero T
		return zero, false
	}

	if len(t.root.items) >= t.maxItems {
		newRoot := &bTreeNode[T]{
			children: []*bTreeNode[T]{t.root},
		}
		newRoot.splitChild(0, t.degree)
		t.root = newRoot
	}

	prev, replaced := t.root.insert(item, t.degree, t.maxItems, t.less)
	if !replaced {
		t.length++
	}
	return prev, replaced
}

func (t *bTree[T]) Delete(key T) (T, bool) {
	if t.root == nil {
		var zero T
		return zero, false
	}

	deleted, ok := t.root.remove(key, t.minItems, t.less)
	if len(t.root.items) == 0 {
		if len(t.root.children) > 0 {
			t.root = t.root.children[0]
		} else {
			t.root = nil
		}
	}
	if ok {
		t.length--
	}
	return deleted, ok
}

func (t *bTree[T]) Ascend(iter func(item T) bool) {
	if t.root == nil {
		return
	}
	t.root.ascend(iter)
}

func (t *bTree[T]) AscendGreaterOrEqual(pivot T, iter func(item T) bool) {
	if t.root == nil {
		return
	}
	t.root.ascendGreaterOrEqual(pivot, iter, t.less)
}

func (n *bTreeNode[T]) find(key T, less func(a, b T) bool) (int, bool) {
	i := sort.Search(len(n.items), func(idx int) bool {
		return !less(n.items[idx], key)
	})
	if i < len(n.items) && !less(key, n.items[i]) {
		return i, true
	}
	return i, false
}

func (n *bTreeNode[T]) splitChild(idx, degree int) {
	full := n.children[idx]
	midIdx := degree - 1
	midItem := full.items[midIdx]

	right := &bTreeNode[T]{
		items: slices.Clone(full.items[midIdx+1:]),
	}
	full.items = slices.Clip(full.items[:midIdx])

	if len(full.children) > 0 {
		right.children = slices.Clone(full.children[degree:])
		full.children = slices.Clip(full.children[:degree])
	}

	n.items = slices.Insert(n.items, idx, midItem)
	n.children = slices.Insert(n.children, idx+1, right)
}

func (n *bTreeNode[T]) insert(item T, degree, maxItems int, less func(a, b T) bool) (T, bool) {
	i, found := n.find(item, less)
	if found {
		prev := n.items[i]
		n.items[i] = item
		return prev, true
	}

	if len(n.children) == 0 {
		n.items = slices.Insert(n.items, i, item)
		var zero T
		return zero, false
	}

	if len(n.children[i].items) >= maxItems {
		n.splitChild(i, degree)
		mid := n.items[i]
		if !less(item, mid) && !less(mid, item) {
			n.items[i] = item
			return mid, true
		}
		if less(mid, item) {
			i++
		}
	}

	return n.children[i].insert(item, degree, maxItems, less)
}

func (n *bTreeNode[T]) remove(key T, minItems int, less func(a, b T) bool) (T, bool) {
	i, found := n.find(key, less)

	if len(n.children) == 0 {
		if !found {
			var zero T
			return zero, false
		}
		deleted := n.items[i]
		n.items = slices.Delete(n.items, i, i+1)
		return deleted, true
	}

	if found {
		deleted := n.items[i]
		left := n.children[i]
		right := n.children[i+1]

		if len(left.items) > minItems {
			pred := left.maxItem()
			n.items[i] = pred
			left.remove(pred, minItems, less)
			return deleted, true
		}
		if len(right.items) > minItems {
			succ := right.minItem()
			n.items[i] = succ
			right.remove(succ, minItems, less)
			return deleted, true
		}

		n.mergeChild(i)
		left.remove(key, minItems, less)
		return deleted, true
	}

	if len(n.children[i].items) <= minItems {
		if i > 0 && len(n.children[i-1].items) > minItems {
			n.borrowFromLeft(i)
		} else if i+1 < len(n.children) && len(n.children[i+1].items) > minItems {
			n.borrowFromRight(i)
		} else if i+1 < len(n.children) {
			n.mergeChild(i)
		} else {
			n.mergeChild(i - 1)
			i--
		}
	}

	return n.children[i].remove(key, minItems, less)
}

func (n *bTreeNode[T]) minItem() T {
	cur := n
	for len(cur.children) > 0 {
		cur = cur.children[0]
	}
	return cur.items[0]
}

func (n *bTreeNode[T]) maxItem() T {
	cur := n
	for len(cur.children) > 0 {
		cur = cur.children[len(cur.children)-1]
	}
	return cur.items[len(cur.items)-1]
}

func (n *bTreeNode[T]) borrowFromLeft(idx int) {
	child := n.children[idx]
	left := n.children[idx-1]

	child.items = slices.Insert(child.items, 0, n.items[idx-1])
	n.items[idx-1] = left.items[len(left.items)-1]
	left.items = slices.Clip(left.items[:len(left.items)-1])

	if len(left.children) > 0 {
		child.children = slices.Insert(child.children, 0, left.children[len(left.children)-1])
		left.children = slices.Clip(left.children[:len(left.children)-1])
	}
}

func (n *bTreeNode[T]) borrowFromRight(idx int) {
	child := n.children[idx]
	right := n.children[idx+1]

	child.items = append(child.items, n.items[idx])
	n.items[idx] = right.items[0]
	right.items = slices.Delete(right.items, 0, 1)

	if len(right.children) > 0 {
		child.children = append(child.children, right.children[0])
		right.children = slices.Delete(right.children, 0, 1)
	}
}

func (n *bTreeNode[T]) mergeChild(idx int) {
	left := n.children[idx]
	right := n.children[idx+1]

	left.items = append(left.items, n.items[idx])
	left.items = append(left.items, right.items...)
	if len(right.children) > 0 {
		left.children = append(left.children, right.children...)
	}

	n.items = slices.Delete(n.items, idx, idx+1)
	n.children = slices.Delete(n.children, idx+1, idx+2)
}

func (n *bTreeNode[T]) ascend(iter func(item T) bool) bool {
	for i := range len(n.items) {
		if len(n.children) > 0 && !n.children[i].ascend(iter) {
			return false
		}
		if !iter(n.items[i]) {
			return false
		}
	}
	if len(n.children) > 0 {
		return n.children[len(n.items)].ascend(iter)
	}
	return true
}

func (n *bTreeNode[T]) ascendGreaterOrEqual(pivot T, iter func(item T) bool, less func(a, b T) bool) bool {
	i, found := n.find(pivot, less)
	if !found && len(n.children) > 0 {
		if !n.children[i].ascendGreaterOrEqual(pivot, iter, less) {
			return false
		}
	}
	for j := i; j < len(n.items); j++ {
		if !iter(n.items[j]) {
			return false
		}
		if len(n.children) > 0 && !n.children[j+1].ascend(iter) {
			return false
		}
	}
	return true
}
