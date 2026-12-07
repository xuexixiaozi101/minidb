package store

import (
	"fmt"
	"sync"
	"testing"
)

func TestMemoryStoreCRUD(t *testing.T) {
	s := NewMemoryStore()

	if _, ok := s.Get("missing"); ok {
		t.Fatalf("expected missing key not to exist")
	}

	for _, kv := range [][2]string{{"app/name", "mini-db"}, {"app/port", "8080"}, {"other", "123"}} {
		if err := s.Put(kv[0], kv[1]); err != nil {
			t.Fatalf("Put(%q) error: %v", kv[0], err)
		}
	}

	got, ok := s.Get("app/name")
	if !ok || got != "mini-db" {
		t.Fatalf("Get(app/name) = (%q, %v), want (%q, true)", got, ok, "mini-db")
	}

	// Overwrite existing key and verify PutWithPrev
	prev, existed, err := s.PutWithPrev("app/name", "mini-db-v2")
	if err != nil {
		t.Fatalf("PutWithPrev error: %v", err)
	}
	if !existed || prev != "mini-db" {
		t.Fatalf("PutWithPrev = (%q, %v), want (%q, true)", prev, existed, "mini-db")
	}
	if got, _ := s.Get("app/name"); got != "mini-db-v2" {
		t.Fatalf("after overwrite Get(app/name) = %q, want %q", got, "mini-db-v2")
	}

	// Prefix query
	prefixed := s.Prefix("app/")
	if len(prefixed) != 2 || prefixed["app/name"] != "mini-db-v2" || prefixed["app/port"] != "8080" {
		t.Fatalf("Prefix(app/) = %v, unexpected entries", prefixed)
	}

	// Delete existing and non-existing
	deleted, err := s.Delete("other")
	if err != nil || !deleted {
		t.Fatalf("Delete(other) = (%v, %v), want (true, nil)", deleted, err)
	}
	deleted2, err := s.Delete("other")
	if err != nil || deleted2 {
		t.Fatalf("second Delete(other) = (%v, %v), want (false, nil)", deleted2, err)
	}
	if _, ok := s.Get("other"); ok {
		t.Fatalf("expected deleted key to be gone")
	}
}

func TestMemoryStoreRangeAndDeleteRange(t *testing.T) {
	s := NewMemoryStore()
	for _, kv := range [][2]string{{"a", "1"}, {"app/1", "one"}, {"app/2", "two"}, {"b", "2"}, {"c", "3"}} {
		if err := s.Put(kv[0], kv[1]); err != nil {
			t.Fatalf("Put(%q) error: %v", kv[0], err)
		}
	}

	// Exact range
	exact := s.Range("app/1", "")
	if len(exact) != 1 || exact[0].Key != "app/1" || exact[0].Value != "one" {
		t.Fatalf("exact Range = %+v, unexpected", exact)
	}

	// Prefix range using PrefixRangeEnd
	pref := s.Range("app/", PrefixRangeEnd("app/"))
	if len(pref) != 2 || pref[0].Key != "app/1" || pref[1].Key != "app/2" {
		t.Fatalf("prefix Range = %+v, unexpected", pref)
	}

	// Half-open range [a, c)
	bounded := s.Range("a", "c")
	if len(bounded) != 4 {
		t.Fatalf("bounded Range len = %d, want 4 (%+v)", len(bounded), bounded)
	}

	// Unbounded range >= "b"
	fromB := s.Range("b", "\x00")
	if len(fromB) != 2 || fromB[0].Key != "b" || fromB[1].Key != "c" {
		t.Fatalf("fromB Range = %+v, unexpected", fromB)
	}

	// Match-all range ("\x00", "\x00")
	all := s.Range("\x00", "\x00")
	if len(all) != 5 {
		t.Fatalf("all Range len = %d, want 5", len(all))
	}

	// DeleteRange for prefix
	deleted, err := s.DeleteRange("app/", PrefixRangeEnd("app/"))
	if err != nil {
		t.Fatalf("DeleteRange error: %v", err)
	}
	if len(deleted) != 2 || deleted[0].Key != "app/1" || deleted[1].Key != "app/2" {
		t.Fatalf("DeleteRange(app/) = %+v, unexpected", deleted)
	}
	if rem := s.Range("app/", PrefixRangeEnd("app/")); len(rem) != 0 {
		t.Fatalf("expected app/ keys to be deleted, remaining: %+v", rem)
	}
}

func TestMemoryStoreConcurrent(t *testing.T) {
	s := NewMemoryStore()
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			key := fmt.Sprintf("k-%d", id%8)
			_ = s.Put(key, fmt.Sprintf("v-%d", id))
			s.Get(key)
			s.Prefix("k-")
			s.Range("k-", PrefixRangeEnd("k-"))
		}(i)
	}
	wg.Wait()
}
