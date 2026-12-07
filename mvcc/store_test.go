package mvcc

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mini-db/lease"
	"mini-db/store"
	"mini-db/wal"
)

func TestMVCCRevisionsAndHistoricalRead(t *testing.T) {
	s, err := NewStore("", wal.Options{})
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer s.Close()

	if s.CurrentRev() != 1 {
		t.Fatalf("initial rev = %d, want 1", s.CurrentRev())
	}

	kv1, prev1, err := s.PutMVCC("k", "v1")
	if err != nil || prev1 != nil {
		t.Fatalf("first PutMVCC = (%+v, %+v, %v)", kv1, prev1, err)
	}
	if kv1.CreateRevision != 2 || kv1.ModRevision != 2 || kv1.Version != 1 {
		t.Fatalf("kv1 metadata = %+v, want create=2 mod=2 ver=1", kv1)
	}

	kv2, prev2, err := s.PutMVCC("k", "v2")
	if err != nil || prev2 == nil || prev2.Value != "v1" {
		t.Fatalf("second PutMVCC = (%+v, %+v, %v)", kv2, prev2, err)
	}
	if kv2.CreateRevision != 2 || kv2.ModRevision != 3 || kv2.Version != 2 {
		t.Fatalf("kv2 metadata = %+v, want create=2 mod=3 ver=2", kv2)
	}

	deleted, delRev, err := s.DeleteRangeMVCC("k", "")
	if err != nil || len(deleted) != 1 || delRev != 4 {
		t.Fatalf("DeleteRangeMVCC = (%+v, %d, %v), want 1 deleted at rev 4", deleted, delRev, err)
	}

	// Deleting a missing key must not advance revision.
	deleted2, delRev2, err := s.DeleteRangeMVCC("k", "")
	if err != nil || len(deleted2) != 0 || delRev2 != 4 {
		t.Fatalf("second DeleteRangeMVCC = (%+v, %d, %v), want 0 deleted at rev 4", deleted2, delRev2, err)
	}

	// Recreate key: CreateRevision and Version reset.
	kv3, prev3, err := s.PutMVCC("k", "v3")
	if err != nil || prev3 != nil {
		t.Fatalf("recreate PutMVCC = (%+v, %+v, %v)", kv3, prev3, err)
	}
	if kv3.CreateRevision != 5 || kv3.ModRevision != 5 || kv3.Version != 1 {
		t.Fatalf("kv3 metadata = %+v, want create=5 mod=5 ver=1", kv3)
	}

	// Point-in-time historical reads.
	at2, curRev, err := s.RangeMVCC("k", "", 2)
	if err != nil || curRev != 5 || len(at2) != 1 || at2[0].Value != "v1" {
		t.Fatalf("Range at rev 2 = (%+v, %d, %v)", at2, curRev, err)
	}
	at3, _, err := s.RangeMVCC("k", "", 3)
	if err != nil || len(at3) != 1 || at3[0].Value != "v2" {
		t.Fatalf("Range at rev 3 = (%+v, %v)", at3, err)
	}
	at4, _, err := s.RangeMVCC("k", "", 4)
	if err != nil || len(at4) != 0 {
		t.Fatalf("Range at rev 4 = (%+v, %v), want empty", at4, err)
	}

	if _, _, err := s.RangeMVCC("k", "", 6); !errors.Is(err, ErrFutureRev) {
		t.Fatalf("Range at future rev err = %v, want ErrFutureRev", err)
	}
}

func TestMVCCCompact(t *testing.T) {
	s, err := NewStore("", wal.Options{})
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer s.Close()

	_, _, _ = s.PutMVCC("a", "1") // rev 2
	_, _, _ = s.PutMVCC("a", "2") // rev 3
	_, _, _ = s.PutMVCC("a", "3") // rev 4
	_, _, _ = s.PutMVCC("b", "x") // rev 5
	_, _, _ = s.DeleteRangeMVCC("b", "") // rev 6

	rev, err := s.Compact(3)
	if err != nil || rev != 6 {
		t.Fatalf("Compact(3) = (%d, %v), want (6, nil)", rev, err)
	}

	// Reads at compactRev (3) still work.
	at3, _, err := s.RangeMVCC("a", "", 3)
	if err != nil || len(at3) != 1 || at3[0].Value != "2" {
		t.Fatalf("Range at compactRev 3 = (%+v, %v)", at3, err)
	}

	// Reads below compactRev return ErrCompacted.
	if _, _, err := s.RangeMVCC("a", "", 2); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Range at rev 2 err = %v, want ErrCompacted", err)
	}

	// Compacting <= compactRev returns ErrCompacted.
	if _, err := s.Compact(3); !errors.Is(err, ErrCompacted) {
		t.Fatalf("re-Compact(3) err = %v, want ErrCompacted", err)
	}

	// Compacting past rev 6 removes tombstoned key "b" from the B-tree index completely.
	if s.index.KeyCount() != 2 {
		t.Fatalf("KeyCount before compact(6) = %d, want 2", s.index.KeyCount())
	}
	if _, err := s.Compact(6); err != nil {
		t.Fatalf("Compact(6) failed: %v", err)
	}
	if s.index.KeyCount() != 1 {
		t.Fatalf("KeyCount after compact(6) = %d, want 1", s.index.KeyCount())
	}
	if _, _, err := s.RangeMVCC("b", "", 5); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Range b at rev 5 err = %v, want ErrCompacted", err)
	}
}

func TestMVCCWatchLiveAndHistorical(t *testing.T) {
	s, err := NewStore("", wal.Options{})
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer s.Close()

	_, _, _ = s.PutMVCC("app/1", "one")   // rev 2
	_, _, _ = s.PutMVCC("other", "ignore") // rev 3

	// 1. Live prefix watch with prev_kv
	liveW, curRev := s.Watch("app/", store.PrefixRangeEnd("app/"), 0, true)
	if curRev != 3 {
		t.Fatalf("liveWatch curRev = %d, want 3", curRev)
	}

	_, _, _ = s.PutMVCC("other", "ignored-2") // rev 4 (should not match)
	_, _, _ = s.PutMVCC("app/1", "one-v2")    // rev 5
	_, _, _ = s.DeleteRangeMVCC("app/1", "")  // rev 6

	select {
	case b := <-liveW.Chan():
		if b.Revision != 5 || len(b.Events) != 1 || b.Events[0].Type != EventPut ||
			b.Events[0].KV.Value != "one-v2" || b.Events[0].PrevKV == nil || b.Events[0].PrevKV.Value != "one" {
			t.Fatalf("unexpected first live watch batch: %+v", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first live watch batch")
	}

	select {
	case b := <-liveW.Chan():
		if b.Revision != 6 || len(b.Events) != 1 || b.Events[0].Type != EventDelete ||
			b.Events[0].PrevKV == nil || b.Events[0].PrevKV.Value != "one-v2" {
			t.Fatalf("unexpected second live watch batch: %+v", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for second live watch batch")
	}

	liveW.Cancel()
	select {
	case _, ok := <-liveW.Chan():
		if ok {
			t.Fatal("expected canceled watcher channel to close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watcher channel close")
	}

	// 2. Historical watch from rev 2 transitions seamlessly into live events without duplicates.
	histW, _ := s.Watch("app/", store.PrefixRangeEnd("app/"), 2, false)
	defer histW.Cancel()

	_, _, _ = s.PutMVCC("app/2", "two") // rev 7

	var gotRevs []int64
	for range 4 {
		select {
		case b := <-histW.Chan():
			gotRevs = append(gotRevs, b.Revision)
			if len(b.Events) != 1 || b.Events[0].PrevKV != nil {
				t.Fatalf("unexpected historical batch (prevKV should be nil): %+v", b)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for historical watch batches, got revs %v", gotRevs)
		}
	}
	wantRevs := []int64{2, 5, 6, 7}
	for i := range wantRevs {
		if gotRevs[i] != wantRevs[i] {
			t.Fatalf("hist watch revs = %v, want %v", gotRevs, wantRevs)
		}
	}

	// 3. Compacted watch receives Canceled + CompactRevision.
	if _, err := s.Compact(5); err != nil {
		t.Fatalf("Compact(5) failed: %v", err)
	}
	compW, _ := s.Watch("app/", store.PrefixRangeEnd("app/"), 2, false)
	select {
	case b := <-compW.Chan():
		if !b.Canceled || b.CompactRevision != 5 {
			t.Fatalf("compacted watch = %+v, want Canceled=true CompactRevision=5", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for compacted watch notification")
	}
}

func TestMVCCWALRestartPreservesRevisions(t *testing.T) {
	dir := t.TempDir()
	s1, err := NewStore(dir, wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStore phase 1 failed: %v", err)
	}

	_, _, _ = s1.PutMVCC("cfg/a", "1") // rev 2
	_, _, _ = s1.PutMVCC("cfg/a", "2") // rev 3
	_, _, _ = s1.PutMVCC("cfg/b", "x") // rev 4
	_, _, _ = s1.DeleteRangeMVCC("cfg/b", "") // rev 5
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1 failed: %v", err)
	}

	s2, err := NewStore(dir, wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStore phase 2 failed: %v", err)
	}
	defer s2.Close()

	if s2.CurrentRev() != 5 {
		t.Fatalf("reopened CurrentRev = %d, want 5", s2.CurrentRev())
	}

	cur, _, err := s2.RangeMVCC("cfg/a", "", 0)
	if err != nil || len(cur) != 1 || cur[0].CreateRevision != 2 || cur[0].ModRevision != 3 || cur[0].Version != 2 || cur[0].Value != "2" {
		t.Fatalf("reopened cfg/a = (%+v, %v)", cur, err)
	}

	at2, _, err := s2.RangeMVCC("cfg/a", "", 2)
	if err != nil || len(at2) != 1 || at2[0].Value != "1" {
		t.Fatalf("reopened historical cfg/a@2 = (%+v, %v)", at2, err)
	}

	// Historical watch also replays events restored from WAL.
	w, _ := s2.Watch("cfg/", store.PrefixRangeEnd("cfg/"), 2, true)
	defer w.Cancel()

	var revs []int64
	for range 4 {
		select {
		case b := <-w.Chan():
			revs = append(revs, b.Revision)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for replayed watch events, got %v", revs)
		}
	}
}

func TestMVCCBTreeOrderedRangeScan(t *testing.T) {
	s, err := NewStore("", wal.Options{})
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer s.Close()

	// Insert 150 keys in scrambled order to trigger multiple B-tree splits.
	for i := range 150 {
		idx := (i * 37) % 150
		key := fmt.Sprintf("k-%03d", idx)
		if err := s.Put(key, fmt.Sprintf("v1-%03d", idx)); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}
	rev1 := s.CurrentRev()

	// Update a subset and delete another subset at newer revisions.
	for i := 50; i < 60; i++ {
		if err := s.Put(fmt.Sprintf("k-%03d", i), fmt.Sprintf("v2-%03d", i)); err != nil {
			t.Fatalf("overwrite k-%03d: %v", i, err)
		}
	}
	if _, _, err := s.DeleteRangeMVCC("k-055", "k-058"); err != nil {
		t.Fatalf("DeleteRange failed: %v", err)
	}

	// Historical range scan [k-050, k-060) at rev1 must return all 10 keys in sorted order with v1 values.
	hist, _, err := s.RangeMVCC("k-050", "k-060", rev1)
	if err != nil {
		t.Fatalf("RangeMVCC rev1 failed: %v", err)
	}
	if len(hist) != 10 {
		t.Fatalf("hist len = %d, want 10", len(hist))
	}
	for i, kv := range hist {
		wantKey := fmt.Sprintf("k-%03d", 50+i)
		wantVal := fmt.Sprintf("v1-%03d", 50+i)
		if kv.Key != wantKey || kv.Value != wantVal {
			t.Fatalf("hist[%d] = (%q, %q), want (%q, %q)", i, kv.Key, kv.Value, wantKey, wantVal)
		}
	}

	// Latest range scan [k-050, k-060) must exclude deleted k-055..k-057 and show v2 values.
	cur, _, err := s.RangeMVCC("k-050", "k-060", 0)
	if err != nil {
		t.Fatalf("RangeMVCC current failed: %v", err)
	}
	if len(cur) != 7 {
		t.Fatalf("cur len = %d, want 7", len(cur))
	}
	for _, kv := range cur {
		if kv.Key >= "k-055" && kv.Key < "k-058" {
			t.Fatalf("unexpected deleted key in range: %q", kv.Key)
		}
		if kv.Value[:3] != "v2-" {
			t.Fatalf("expected updated v2 value for %q, got %q", kv.Key, kv.Value)
		}
	}
}

func TestMVCCLeaseAttachAndAutoExpire(t *testing.T) {
	s, err := NewStore("", wal.Options{})
	if err != nil {
		t.Fatalf("NewStore failed: %v", err)
	}
	defer s.Close()

	// Attaching to non-existent lease returns ErrLeaseNotFound.
	if _, _, err := s.PutWithLease("eph/bad", "v", 999); !errors.Is(err, lease.ErrLeaseNotFound) {
		t.Fatalf("PutWithLease invalid lease err = %v, want ErrLeaseNotFound", err)
	}

	info, _, err := s.GrantLease(0, 1)
	if err != nil || info.ID <= 0 {
		t.Fatalf("GrantLease failed: (%+v, %v)", info, err)
	}

	w, _ := s.Watch("eph/", store.PrefixRangeEnd("eph/"), 0, true)
	defer w.Cancel()

	kv, _, err := s.PutWithLease("eph/1", "temp", info.ID)
	if err != nil || kv.Lease != info.ID {
		t.Fatalf("PutWithLease = (%+v, %v), want lease=%d", kv, err, info.ID)
	}

	// Consume PUT event from Watch.
	select {
	case b := <-w.Chan():
		if len(b.Events) != 1 || b.Events[0].Type != EventPut || b.Events[0].KV.Lease != info.ID {
			t.Fatalf("unexpected PUT watch batch: %+v", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for PUT watch event")
	}

	// Renew once, then let TTL expire and verify key is auto-deleted + Watch receives DELETE.
	if _, _, err := s.RenewLease(info.ID); err != nil {
		t.Fatalf("RenewLease failed: %v", err)
	}

	select {
	case b := <-w.Chan():
		if len(b.Events) != 1 || b.Events[0].Type != EventDelete || b.Events[0].KV.Key != "eph/1" {
			t.Fatalf("unexpected DELETE watch batch: %+v", b)
		}
	case <-time.After(2500 * time.Millisecond):
		t.Fatal("timed out waiting for lease expiration DELETE event")
	}

	if _, ok := s.Get("eph/1"); ok {
		t.Fatal("expected eph/1 to be deleted after lease expiration")
	}
}

func TestMVCCBPlusTreePersistenceAndLargeValues(t *testing.T) {
	dir := t.TempDir()
	s1, err := NewStore(dir, wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStore phase 1: %v", err)
	}

	largeVal := strings.Repeat("Z", 8192+33)
	if err := s1.Put("blob/big", largeVal); err != nil {
		t.Fatalf("Put largeVal: %v", err)
	}
	if err := s1.Put("cfg/v", "1"); err != nil {
		t.Fatalf("Put cfg/v 1: %v", err)
	}
	if err := s1.Put("cfg/v", "2"); err != nil {
		t.Fatalf("Put cfg/v 2: %v", err)
	}
	if _, err := s1.Compact(3); err != nil {
		t.Fatalf("Compact(3): %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	dbPath := filepath.Join(dir, dbFileName)
	if info, err := os.Stat(dbPath); err != nil || info.Size() == 0 {
		t.Fatalf("expected non-empty B+ tree file %s, stat=(%v, %v)", dbPath, info, err)
	}

	s2, err := NewStore(dir, wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewStore phase 2: %v", err)
	}
	defer s2.Close()

	if s2.CurrentRev() != 4 || s2.CompactRev() != 3 {
		t.Fatalf("reopened rev=%d compactRev=%d, want 4 and 3", s2.CurrentRev(), s2.CompactRev())
	}
	if got, ok := s2.Get("blob/big"); !ok || got != largeVal {
		t.Fatalf("reopened blob/big mismatch: ok=%v len=%d", ok, len(got))
	}
	if _, _, err := s2.RangeMVCC("cfg/v", "", 2); !errors.Is(err, ErrCompacted) {
		t.Fatalf("reopened compacted read err = %v, want ErrCompacted", err)
	}
	at3, _, err := s2.RangeMVCC("cfg/v", "", 3)
	if err != nil || len(at3) != 1 || at3[0].Value != "1" {
		t.Fatalf("reopened historical cfg/v@3 = (%+v, %v), want 1", at3, err)
	}
}
