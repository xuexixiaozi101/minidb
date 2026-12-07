package store

import (
	"errors"
	"fmt"
	"sync"

	"mini-db/wal"
)

// ErrStoreClosed is returned when writing to a closed WALStore.
var ErrStoreClosed = errors.New("store: closed")

// WALStore persists every mutation to a write-ahead log before updating the in-memory state.
type WALStore struct {
	mu     sync.RWMutex
	mem    *MemoryStore
	wal    *wal.WAL
	closed bool
}

// NewWALStore opens the WAL in dir, replays any existing records into memory,
// and returns a concurrency-safe persistent Store.
func NewWALStore(dir string, opts wal.Options) (*WALStore, error) {
	w, records, err := wal.Open(dir, opts)
	if err != nil {
		return nil, err
	}

	mem := NewMemoryStore()
	for _, rec := range records {
		switch rec.Op {
		case wal.OpPut:
			_ = mem.Put(rec.Key, rec.Value)
		case wal.OpDelete:
			_, _ = mem.Delete(rec.Key)
		case wal.OpDeleteRange:
			_, _ = mem.DeleteRange(rec.Key, rec.RangeEnd)
		default:
			_ = w.Close()
			return nil, fmt.Errorf("store: unexpected WAL op %d", rec.Op)
		}
	}

	return &WALStore{
		mem: mem,
		wal: w,
	}, nil
}

// Get retrieves the value for key and reports whether it exists.
func (s *WALStore) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mem.Get(key)
}

// Prefix returns a snapshot copy of all key-value pairs whose keys start with prefix.
func (s *WALStore) Prefix(prefix string) map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mem.Prefix(prefix)
}

// Range returns key-value pairs in [key, rangeEnd) sorted lexicographically by key.
func (s *WALStore) Range(key, rangeEnd string) []Entry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mem.Range(key, rangeEnd)
}

// Put persists the mutation to the WAL before updating memory.
func (s *WALStore) Put(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrStoreClosed
	}
	if err := s.wal.Append(wal.Record{Op: wal.OpPut, Key: key, Value: value}); err != nil {
		return err
	}
	return s.mem.Put(key, value)
}

// PutWithPrev persists the mutation to the WAL before updating memory and returns the prior value.
func (s *WALStore) PutWithPrev(key, value string) (string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return "", false, ErrStoreClosed
	}
	if err := s.wal.Append(wal.Record{Op: wal.OpPut, Key: key, Value: value}); err != nil {
		return "", false, err
	}
	return s.mem.PutWithPrev(key, value)
}

// Delete removes a key, persisting the deletion to the WAL only when the key exists.
func (s *WALStore) Delete(key string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return false, ErrStoreClosed
	}
	if _, ok := s.mem.Get(key); !ok {
		return false, nil
	}
	if err := s.wal.Append(wal.Record{Op: wal.OpDelete, Key: key}); err != nil {
		return false, err
	}
	return s.mem.Delete(key)
}

// DeleteRange atomically deletes keys in [key, rangeEnd), persisting to the WAL only when at least one key matches.
func (s *WALStore) DeleteRange(key, rangeEnd string) ([]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrStoreClosed
	}
	if len(s.mem.Range(key, rangeEnd)) == 0 {
		return nil, nil
	}
	if err := s.wal.Append(wal.Record{Op: wal.OpDeleteRange, Key: key, RangeEnd: rangeEnd}); err != nil {
		return nil, err
	}
	return s.mem.DeleteRange(key, rangeEnd)
}

// Close closes the underlying WAL.
func (s *WALStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true
	return s.wal.Close()
}
