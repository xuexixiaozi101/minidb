package lease

import (
	"errors"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrLeaseNotFound = errors.New("lease: not found")
	ErrLeaseExists   = errors.New("lease: already exists")
	ErrInvalidTTL    = errors.New("lease: TTL must be > 0")
)

const defaultTickInterval = 100 * time.Millisecond

// LeaseInfo describes a lease's remaining TTL, granted TTL, and optional attached keys.
type LeaseInfo struct {
	ID         int64
	TTL        int64
	GrantedTTL int64
	Keys       []string
}

type entry struct {
	id     int64
	ttl    int64
	expiry time.Time
	keys   map[string]struct{}
}

// Lessor manages TTL leases and key attachments, modeled after etcd/server/lease/lessor.go.
type Lessor struct {
	mu           sync.Mutex
	leases       map[int64]*entry
	keyLeases    map[string]int64
	nextID       atomic.Int64
	isPrimary    bool
	onExpire     func(id int64)
	tickInterval time.Duration

	stopCh    chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

// NewLessor creates a Lessor that checks for expired leases every tickInterval.
// The Lessor starts demoted; call Promote() to enable expiration callbacks.
func NewLessor(tickInterval time.Duration, onExpire func(id int64)) *Lessor {
	if tickInterval <= 0 {
		tickInterval = defaultTickInterval
	}
	l := &Lessor{
		leases:       make(map[int64]*entry),
		keyLeases:    make(map[string]int64),
		onExpire:     onExpire,
		tickInterval: tickInterval,
		stopCh:       make(chan struct{}),
		done:         make(chan struct{}),
	}
	go l.run()
	return l
}

// SetOnExpire updates the callback invoked when a lease expires while promoted.
func (l *Lessor) SetOnExpire(fn func(id int64)) {
	l.mu.Lock()
	l.onExpire = fn
	l.mu.Unlock()
}

// Promote activates TTL expiration for all leases (called when a node becomes leader or standalone).
func (l *Lessor) Promote() {
	l.mu.Lock()
	l.isPrimary = true
	now := time.Now()
	for _, e := range l.leases {
		if e.expiry.IsZero() {
			e.expiry = now.Add(time.Duration(e.ttl) * time.Second)
		}
	}
	l.mu.Unlock()
}

// Demote disables TTL expiration (called when a node steps down to follower).
func (l *Lessor) Demote() {
	l.mu.Lock()
	l.isPrimary = false
	for _, e := range l.leases {
		e.expiry = time.Time{}
	}
	l.mu.Unlock()
}

// Grant creates a lease with the given TTL in seconds. When id == 0, a positive ID is allocated.
func (l *Lessor) Grant(id, ttl int64) (LeaseInfo, error) {
	if ttl <= 0 {
		return LeaseInfo{}, ErrInvalidTTL
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if id == 0 {
		for {
			cand := l.nextID.Add(1)
			if cand > 0 {
				if _, exists := l.leases[cand]; !exists {
					id = cand
					break
				}
			}
		}
	} else {
		if _, exists := l.leases[id]; exists {
			return LeaseInfo{}, ErrLeaseExists
		}
	}

	e := &entry{
		id:   id,
		ttl:  ttl,
		keys: make(map[string]struct{}),
	}
	if l.isPrimary {
		e.expiry = time.Now().Add(time.Duration(ttl) * time.Second)
	}
	l.leases[id] = e

	return LeaseInfo{
		ID:         id,
		TTL:        ttl,
		GrantedTTL: ttl,
	}, nil
}

// Revoke removes a lease and returns its attached keys sorted lexicographically.
func (l *Lessor) Revoke(id int64) ([]string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	e, ok := l.leases[id]
	if !ok {
		return nil, ErrLeaseNotFound
	}
	delete(l.leases, id)

	var keys []string
	if len(e.keys) > 0 {
		keys = make([]string, 0, len(e.keys))
		for k := range e.keys {
			delete(l.keyLeases, k)
			keys = append(keys, k)
		}
		slices.Sort(keys)
	}
	return keys, nil
}

// Renew refreshes a lease's expiration deadline and returns its granted TTL.
func (l *Lessor) Renew(id int64) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	e, ok := l.leases[id]
	if !ok {
		return 0, ErrLeaseNotFound
	}
	if l.isPrimary {
		now := time.Now()
		if !e.expiry.IsZero() && !now.Before(e.expiry) {
			return 0, ErrLeaseNotFound
		}
		e.expiry = now.Add(time.Duration(e.ttl) * time.Second)
	}
	return e.ttl, nil
}

// TimeToLive returns remaining TTL, granted TTL, and optionally sorted attached keys.
func (l *Lessor) TimeToLive(id int64, includeKeys bool) (LeaseInfo, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	e, ok := l.leases[id]
	if !ok {
		return LeaseInfo{}, ErrLeaseNotFound
	}

	ttl := e.ttl
	if l.isPrimary && !e.expiry.IsZero() {
		rem := time.Until(e.expiry)
		if rem <= 0 {
			ttl = 0
		} else {
			ttl = int64(math.Ceil(rem.Seconds()))
		}
	}

	info := LeaseInfo{
		ID:         e.id,
		TTL:        ttl,
		GrantedTTL: e.ttl,
	}
	if includeKeys && len(e.keys) > 0 {
		info.Keys = make([]string, 0, len(e.keys))
		for k := range e.keys {
			info.Keys = append(info.Keys, k)
		}
		slices.Sort(info.Keys)
	}
	return info, nil
}

// Attach associates key with lease id (detaching from any previous lease).
// If id == 0, key is detached from any existing lease.
func (l *Lessor) Attach(id int64, key string) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	if id == 0 {
		l.detachLocked(key)
		return nil
	}

	e, ok := l.leases[id]
	if !ok {
		return ErrLeaseNotFound
	}
	l.detachLocked(key)
	e.keys[key] = struct{}{}
	l.keyLeases[key] = id
	return nil
}

// Detach removes key from its attached lease, if any.
func (l *Lessor) Detach(key string) {
	l.mu.Lock()
	l.detachLocked(key)
	l.mu.Unlock()
}

func (l *Lessor) detachLocked(key string) {
	oldID, ok := l.keyLeases[key]
	if !ok {
		return
	}
	delete(l.keyLeases, key)
	if oldEntry, exists := l.leases[oldID]; exists {
		delete(oldEntry.keys, key)
	}
}

// Close stops the background expiration loop and waits for it to exit.
func (l *Lessor) Close() {
	l.closeOnce.Do(func() {
		close(l.stopCh)
		<-l.done
	})
}

func (l *Lessor) run() {
	defer close(l.done)
	ticker := time.NewTicker(l.tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-l.stopCh:
			return
		case <-ticker.C:
			l.expireOnce()
		}
	}
}

func (l *Lessor) expireOnce() {
	l.mu.Lock()
	if !l.isPrimary || l.onExpire == nil {
		l.mu.Unlock()
		return
	}

	now := time.Now()
	var expired []int64
	for id, e := range l.leases {
		if !e.expiry.IsZero() && !now.Before(e.expiry) {
			expired = append(expired, id)
			// Backoff retry deadline while revocation is in flight.
			e.expiry = now.Add(500 * time.Millisecond)
		}
	}
	fn := l.onExpire
	l.mu.Unlock()

	for _, id := range expired {
		fn(id)
	}
}
