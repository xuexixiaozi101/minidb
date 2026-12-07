package lease

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestLessorGrantAttachRenewRevoke(t *testing.T) {
	l := NewLessor(50*time.Millisecond, nil)
	defer l.Close()
	l.Promote()

	if _, err := l.Grant(0, 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("Grant ttl=0 err = %v, want ErrInvalidTTL", err)
	}

	info1, err := l.Grant(0, 10)
	if err != nil || info1.ID <= 0 || info1.TTL != 10 || info1.GrantedTTL != 10 {
		t.Fatalf("Grant auto ID = (%+v, %v)", info1, err)
	}

	if _, err := l.Grant(42, 5); err != nil {
		t.Fatalf("Grant explicit ID 42 failed: %v", err)
	}
	if _, err := l.Grant(42, 5); !errors.Is(err, ErrLeaseExists) {
		t.Fatalf("duplicate Grant err = %v, want ErrLeaseExists", err)
	}

	if err := l.Attach(999, "k"); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("Attach missing lease err = %v, want ErrLeaseNotFound", err)
	}
	if err := l.Attach(info1.ID, "b"); err != nil {
		t.Fatalf("Attach b failed: %v", err)
	}
	if err := l.Attach(info1.ID, "a"); err != nil {
		t.Fatalf("Attach a failed: %v", err)
	}
	// Re-attach "b" to lease 42 moves it off info1.
	if err := l.Attach(42, "b"); err != nil {
		t.Fatalf("re-attach b failed: %v", err)
	}

	ttlInfo, err := l.TimeToLive(info1.ID, true)
	if err != nil || !slices.Equal(ttlInfo.Keys, []string{"a"}) {
		t.Fatalf("TimeToLive(info1) = (%+v, %v), want keys=[a]", ttlInfo, err)
	}

	if ttl, err := l.Renew(42); err != nil || ttl != 5 {
		t.Fatalf("Renew(42) = (%d, %v), want (5, nil)", ttl, err)
	}

	keys, err := l.Revoke(42)
	if err != nil || !slices.Equal(keys, []string{"b"}) {
		t.Fatalf("Revoke(42) = (%v, %v), want [b]", keys, err)
	}
	if _, err := l.Revoke(42); !errors.Is(err, ErrLeaseNotFound) {
		t.Fatalf("second Revoke(42) err = %v, want ErrLeaseNotFound", err)
	}
}

func TestLessorAutoExpirationAndPromoteDemote(t *testing.T) {
	var (
		mu      sync.Mutex
		expired []int64
	)
	var l *Lessor
	l = NewLessor(50*time.Millisecond, func(id int64) {
		mu.Lock()
		expired = append(expired, id)
		mu.Unlock()
		_, _ = l.Revoke(id)
	})
	defer l.Close()

	// While demoted, leases must NOT expire.
	info, err := l.Grant(0, 1)
	if err != nil {
		t.Fatalf("Grant failed: %v", err)
	}
	time.Sleep(1150 * time.Millisecond)
	mu.Lock()
	count := len(expired)
	mu.Unlock()
	if count != 0 {
		t.Fatalf("demoted lessor expired %d leases, want 0", count)
	}

	// Promote and verify renewal keeps lease alive, then letting it expire fires onExpire.
	l.Promote()
	time.Sleep(600 * time.Millisecond)
	if _, err := l.Renew(info.ID); err != nil {
		t.Fatalf("Renew failed: %v", err)
	}
	time.Sleep(600 * time.Millisecond)
	mu.Lock()
	count = len(expired)
	mu.Unlock()
	if count != 0 {
		t.Fatalf("renewed lease expired too early: %d", count)
	}

	deadline := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(deadline) {
		mu.Lock()
		done := len(expired) == 1 && expired[0] == info.ID
		mu.Unlock()
		if done {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("expected lease %d to auto-expire after promote, expired=%v", info.ID, expired)
}
