package backend

import (
	"container/list"
	"slices"
	"sync/atomic"
)

const defaultPageCacheSize = 256 // 256 * 4 KiB = 1 MiB

type cacheEntry struct {
	pageID uint64
	data   []byte
}

// pageCache is a bounded LRU cache for 4 KiB B+ tree pages.
// Callers must hold the owning BPlusTree/pager lock.
type pageCache struct {
	capacity int
	ll       *list.List
	items    map[uint64]*list.Element
	hits     atomic.Uint64
	misses   atomic.Uint64
}

func newPageCache(capacity int) *pageCache {
	if capacity == 0 {
		capacity = defaultPageCacheSize
	}
	if capacity < 0 {
		return nil
	}
	return &pageCache{
		capacity: capacity,
		ll:       list.New(),
		items:    make(map[uint64]*list.Element, capacity),
	}
}

func (c *pageCache) Get(pageID uint64) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	if elem, ok := c.items[pageID]; ok {
		c.ll.MoveToFront(elem)
		c.hits.Add(1)
		return slices.Clone(elem.Value.(*cacheEntry).data), true
	}
	c.misses.Add(1)
	return nil, false
}

func (c *pageCache) Put(pageID uint64, data []byte) {
	if c == nil {
		return
	}
	cp := slices.Clone(data)
	if elem, ok := c.items[pageID]; ok {
		elem.Value.(*cacheEntry).data = cp
		c.ll.MoveToFront(elem)
		return
	}
	elem := c.ll.PushFront(&cacheEntry{pageID: pageID, data: cp})
	c.items[pageID] = elem
	if c.ll.Len() > c.capacity {
		oldest := c.ll.Back()
		if oldest != nil {
			c.ll.Remove(oldest)
			delete(c.items, oldest.Value.(*cacheEntry).pageID)
		}
	}
}

func (c *pageCache) Delete(pageID uint64) {
	if c == nil {
		return
	}
	if elem, ok := c.items[pageID]; ok {
		c.ll.Remove(elem)
		delete(c.items, pageID)
	}
}

func (c *pageCache) Hits() uint64 {
	if c == nil {
		return 0
	}
	return c.hits.Load()
}

func (c *pageCache) Misses() uint64 {
	if c == nil {
		return 0
	}
	return c.misses.Load()
}
