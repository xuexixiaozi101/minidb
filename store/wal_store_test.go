package store

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"mini-db/wal"
)

func TestWALStorePersistence(t *testing.T) {
	dir := t.TempDir()
	s, err := NewWALStore(dir, wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewWALStore failed: %v", err)
	}

	if err := s.Put("app/name", "mini-db"); err != nil {
		t.Fatalf("Put app/name failed: %v", err)
	}
	if err := s.Put("app/port", "2379"); err != nil {
		t.Fatalf("Put app/port failed: %v", err)
	}
	prev, existed, err := s.PutWithPrev("app/name", "mini-db-v2")
	if err != nil || !existed || prev != "mini-db" {
		t.Fatalf("PutWithPrev = (%q, %v, %v), want (mini-db, true, nil)", prev, existed, err)
	}
	if err := s.Put("tmp/a", "1"); err != nil {
		t.Fatalf("Put tmp/a failed: %v", err)
	}
	if err := s.Put("tmp/b", "2"); err != nil {
		t.Fatalf("Put tmp/b failed: %v", err)
	}
	if err := s.Put("keep", "yes"); err != nil {
		t.Fatalf("Put keep failed: %v", err)
	}
	if deleted, err := s.Delete("app/port"); err != nil || !deleted {
		t.Fatalf("Delete app/port = (%v, %v), want (true, nil)", deleted, err)
	}
	if deleted, err := s.DeleteRange("tmp/", PrefixRangeEnd("tmp/")); err != nil || len(deleted) != 2 {
		t.Fatalf("DeleteRange tmp/ = (%+v, %v), want 2 entries", deleted, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen from the same WAL directory and verify exact state.
	s2, err := NewWALStore(dir, wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("reopen NewWALStore failed: %v", err)
	}
	defer s2.Close()

	gotAll := s2.Range("\x00", "\x00")
	wantAll := []Entry{
		{Key: "app/name", Value: "mini-db-v2"},
		{Key: "keep", Value: "yes"},
	}
	if !slices.Equal(gotAll, wantAll) {
		t.Fatalf("reopened entries = %+v, want %+v", gotAll, wantAll)
	}
}

func TestWALStoreWriteAfterCloseDoesNotMutateMemory(t *testing.T) {
	dir := t.TempDir()
	s, err := NewWALStore(dir, wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewWALStore failed: %v", err)
	}
	if err := s.Put("k1", "v1"); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	if err := s.Put("k1", "v2"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("Put after Close err = %v, want ErrStoreClosed", err)
	}
	if _, _, err := s.PutWithPrev("k2", "v2"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("PutWithPrev after Close err = %v, want ErrStoreClosed", err)
	}
	if _, err := s.Delete("k1"); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("Delete after Close err = %v, want ErrStoreClosed", err)
	}
	if _, err := s.DeleteRange("k1", ""); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("DeleteRange after Close err = %v, want ErrStoreClosed", err)
	}

	if got, ok := s.Get("k1"); !ok || got != "v1" {
		t.Fatalf("in-memory state mutated after failed writes: Get(k1) = (%q, %v)", got, ok)
	}
}

func TestWALStoreConcurrent(t *testing.T) {
	dir := t.TempDir()
	s, err := NewWALStore(dir, wal.Options{Sync: false})
	if err != nil {
		t.Fatalf("NewWALStore failed: %v", err)
	}

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("k-%d", id%4)
			if err := s.Put(key, fmt.Sprintf("v-%d", id)); err != nil {
				t.Errorf("Put(%q) error: %v", key, err)
			}
			s.Get(key)
			s.Range("k-", PrefixRangeEnd("k-"))
		}(i)
	}
	wg.Wait()

	wantSnapshot := s.Range("\x00", "\x00")
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	s2, err := NewWALStore(dir, wal.Options{})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer s2.Close()

	gotSnapshot := s2.Range("\x00", "\x00")
	if !slices.Equal(gotSnapshot, wantSnapshot) {
		t.Fatalf("reopened snapshot = %+v, want %+v", gotSnapshot, wantSnapshot)
	}
}
