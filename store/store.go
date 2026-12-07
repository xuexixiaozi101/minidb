package store

import (
	"maps"
	"slices"
	"strings"
	"sync"
)

// Entry represents a single key-value pair returned by range operations.
type Entry struct {
	Key   string
	Value string
}

// Store defines the basic key-value operations for our database engine.
// Keeping this behind an interface lets us swap in WAL-backed, MVCC, or Raft-replicated
// implementations in later steps without rewriting the network layer.
type Store interface {
	Get(key string) (string, bool)
	Put(key, value string) error
	PutWithPrev(key, value string) (prev string, existed bool, err error)
	Delete(key string) (bool, error)
	Prefix(prefix string) map[string]string
	Range(key, rangeEnd string) []Entry
	DeleteRange(key, rangeEnd string) ([]Entry, error)
}

// MemoryStore is a concurrency-safe in-memory key-value store.
type MemoryStore struct {
	mu   sync.RWMutex
	data map[string]string
}

// NewMemoryStore creates an initialized MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		data: make(map[string]string),
	}
}

// Get retrieves the value for key and reports whether it exists.
func (s *MemoryStore) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	val, ok := s.data[key]
	return val, ok
}

// Put inserts or updates a key-value pair.
func (s *MemoryStore) Put(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
	return nil
}

// PutWithPrev inserts or updates a key-value pair and returns the previous value if it existed.
func (s *MemoryStore) PutWithPrev(key, value string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, ok := s.data[key]
	s.data[key] = value
	return prev, ok, nil
}

// Delete removes a key and reports whether it existed before deletion.
func (s *MemoryStore) Delete(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.data[key]; !ok {
		return false, nil
	}
	delete(s.data, key)
	return true, nil
}

// Prefix returns a snapshot copy of all key-value pairs whose keys start with prefix.
func (s *MemoryStore) Prefix(prefix string) map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if prefix == "" {
		return maps.Clone(s.data)
	}
	res := make(map[string]string)
	for k, v := range s.data {
		if strings.HasPrefix(k, prefix) {
			res[k] = v
		}
	}
	return res
}

// Range returns key-value pairs in [key, rangeEnd) sorted lexicographically by key.
// Following etcd semantics:
//   - If rangeEnd is empty, only the exact key is returned.
//   - If rangeEnd is "\x00", all keys >= key are returned (or all keys if key is also "\x00").
//   - Otherwise, all keys k with key <= k < rangeEnd are returned.
func (s *MemoryStore) Range(key, rangeEnd string) []Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if rangeEnd == "" {
		val, ok := s.data[key]
		if !ok {
			return nil
		}
		return []Entry{{Key: key, Value: val}}
	}

	var entries []Entry
	for k, v := range s.data {
		if inRange(k, key, rangeEnd) {
			entries = append(entries, Entry{Key: k, Value: v})
		}
	}
	sortEntries(entries)
	return entries
}

// DeleteRange atomically deletes all keys in [key, rangeEnd) and returns the deleted entries
// sorted lexicographically by key.
func (s *MemoryStore) DeleteRange(key, rangeEnd string) ([]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if rangeEnd == "" {
		val, ok := s.data[key]
		if !ok {
			return nil, nil
		}
		delete(s.data, key)
		return []Entry{{Key: key, Value: val}}, nil
	}

	var deleted []Entry
	for k, v := range s.data {
		if inRange(k, key, rangeEnd) {
			deleted = append(deleted, Entry{Key: k, Value: v})
			delete(s.data, k)
		}
	}
	sortEntries(deleted)
	return deleted, nil
}

// PrefixRangeEnd computes the exclusive upper bound for prefix queries, matching etcd's GetPrefixRangeEnd.
func PrefixRangeEnd(prefix string) string {
	end := []byte(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return string(end[:i+1])
		}
	}
	return "\x00"
}

func inRange(k, key, rangeEnd string) bool {
	if rangeEnd == "\x00" {
		if key == "\x00" {
			return true
		}
		return k >= key
	}
	return k >= key && k < rangeEnd
}

func sortEntries(entries []Entry) {
	slices.SortFunc(entries, func(a, b Entry) int {
		return strings.Compare(a.Key, b.Key)
	})
}
