package mvcc

import (
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"mini-db/backend"
	"mini-db/lease"
	"mini-db/store"
	"mini-db/wal"
)

var (
	ErrCompacted = errors.New("mvcc: required revision has been compacted")
	ErrFutureRev = errors.New("mvcc: required revision is a future revision")
	ErrClosed    = errors.New("mvcc: store closed")
)

const (
	dbFileName         = "mvcc.db"
	mvccRecordHdrBytes = 1 + 8*4 + 4 + 4 // tombstone + 4*int64 + keyLen + valLen
)

// KeyValue holds a versioned key-value pair modeled after etcd's mvccpb.KeyValue.
type KeyValue struct {
	Key            string
	Value          string
	CreateRevision int64
	ModRevision    int64
	Version        int64
	Lease          int64
}

// EventType identifies the kind of MVCC mutation event.
type EventType int32

const (
	EventPut    EventType = 0
	EventDelete EventType = 1
)

// Event represents a single mutation emitted by MVCC writes and Watch streams.
type Event struct {
	Type   EventType
	KV     KeyValue
	PrevKV *KeyValue
}

type mvccRecord struct {
	kv        KeyValue
	tombstone bool
}

// Store is a multi-version key-value store combining an in-memory B-tree index (key -> []Revision)
// with an on-disk 4 KiB page-based B+ tree (Revision -> KeyValue/Tombstone), optional WAL,
// Lease TTL management, and Watch streams, modeled after etcd/server/storage/mvcc.
type Store struct {
	mu         sync.RWMutex
	currentRev int64
	compactRev int64
	index      *treeIndex
	db         *backend.BPlusTree
	wal        *wal.WAL
	walSeq     uint64
	lessor     *lease.Lessor

	nextWatchID int64
	watchers    map[int64]*Watcher
	closed      bool
}

// NewStore creates a standalone MVCC Store. When dataDir is non-empty, it persists MVCC records
// in <dataDir>/mvcc.db (CoW B+ tree with periodic batch commit) alongside the WAL in dataDir.
func NewStore(dataDir string, opts wal.Options) (*Store, error) {
	dbPath := ""
	var batchInterval time.Duration
	if dataDir != "" {
		dbPath = filepath.Join(dataDir, dbFileName)
		batchInterval = 10 * time.Millisecond
	}

	s, err := openBaseStore(dbPath, opts.Sync, batchInterval)
	if err != nil {
		return nil, err
	}

	if dataDir == "" {
		return s, nil
	}

	w, records, err := wal.Open(dataDir, opts)
	if err != nil {
		_ = s.Close()
		return nil, err
	}
	s.wal = w
	s.walSeq = s.db.ConsistentIndex()

	if uint64(len(records)) > s.walSeq {
		for _, rec := range records[s.walSeq:] {
			var applyErr error
			nextSeq := s.walSeq + 1
			switch rec.Op {
			case wal.OpPut:
				_, _, applyErr = s.applyPutWithLeaseLocked(rec.Key, rec.Value, 0, nextSeq, false)
			case wal.OpDelete:
				_, _, applyErr = s.applyDeleteRangeLocked(rec.Key, "", nextSeq, false)
			case wal.OpDeleteRange:
				_, _, applyErr = s.applyDeleteRangeLocked(rec.Key, rec.RangeEnd, nextSeq, false)
			default:
				applyErr = fmt.Errorf("mvcc: unexpected WAL op %d", rec.Op)
			}
			if applyErr != nil {
				_ = s.Close()
				return nil, applyErr
			}
			s.walSeq = nextSeq
		}
		if err := s.db.ForceCommit(); err != nil {
			_ = s.Close()
			return nil, err
		}
	}

	return s, nil
}

// NewStoreWithBackend opens an MVCC Store backed directly by an on-disk B+ tree at dbPath
// without a standalone WAL (used by RaftStore, which owns the Raft WAL).
func NewStoreWithBackend(dbPath string, syncDB bool) (*Store, error) {
	var batchInterval time.Duration
	if dbPath != "" {
		batchInterval = 10 * time.Millisecond
	}
	return openBaseStore(dbPath, syncDB, batchInterval)
}

func openBaseStore(dbPath string, syncDB bool, batchInterval time.Duration) (*Store, error) {
	db, err := backend.Open(dbPath, backend.Options{
		Sync:          syncDB,
		BatchInterval: batchInterval,
	})
	if err != nil {
		return nil, err
	}

	s := &Store{
		currentRev: 1,
		compactRev: db.CompactRev(),
		index:      newTreeIndex(),
		db:         db,
		watchers:   make(map[int64]*Watcher),
	}

	// Rebuild the lightweight in-memory B-tree index from the on-disk B+ tree leaf chain.
	if err := db.Scan(backend.RevKey{}, backend.RevKey{}, func(rk backend.RevKey, raw []byte) bool {
		rec, decErr := decodeMVCCRecord(raw)
		if decErr != nil {
			err = decErr
			return false
		}
		if int64(rk.Main) > s.currentRev {
			s.currentRev = int64(rk.Main)
		}
		if rec.tombstone {
			s.index.Tombstone(rec.kv.Key, rk)
		} else {
			s.index.Put(rec.kv.Key, rk)
		}
		return true
	}); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if s.compactRev > s.currentRev {
		s.currentRev = s.compactRev
	}

	s.lessor = lease.NewLessor(100*time.Millisecond, func(id int64) {
		go func() {
			_, _ = s.RevokeLease(id)
		}()
	})
	s.lessor.Promote()
	return s, nil
}

// ConsistentIndex returns the persisted consistent WAL/Raft index from the B+ tree Meta Page.
func (s *Store) ConsistentIndex() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.db.ConsistentIndex()
}

// SetConsistentIndex persists the consistent WAL/Raft index in the B+ tree Meta Page.
func (s *Store) SetConsistentIndex(idx uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	return s.db.SetConsistentIndex(idx)
}

// ConfigureExternalLessor demotes the internal lessor and replaces its expiration callback.
// Used by RaftStore so only the Raft leader triggers replicated lease revocations.
func (s *Store) ConfigureExternalLessor(onExpire func(id int64)) {
	s.lessor.Demote()
	s.lessor.SetOnExpire(onExpire)
}

// PromoteLessor activates lease expiration timers on this store.
func (s *Store) PromoteLessor() {
	s.lessor.Promote()
}

// DemoteLessor pauses lease expiration timers on this store.
func (s *Store) DemoteLessor() {
	s.lessor.Demote()
}

// CurrentRev returns the current global MVCC revision.
func (s *Store) CurrentRev() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.currentRev
}

// CompactRev returns the latest compacted revision (0 if never compacted).
func (s *Store) CompactRev() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.compactRev
}

// PutMVCC stores key/value with no lease, advancing the global revision.
func (s *Store) PutMVCC(key, value string) (KeyValue, *KeyValue, error) {
	return s.PutWithLease(key, value, 0)
}

// PutWithLease stores key/value attached to leaseID (0 detaches any previous lease),
// writing to WAL (if configured), persisting the record into the B+ tree, and updating the B-tree index.
func (s *Store) PutWithLease(key, value string, leaseID int64) (KeyValue, *KeyValue, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return KeyValue{}, nil, ErrClosed
	}
	if leaseID != 0 {
		if _, err := s.lessor.TimeToLive(leaseID, false); err != nil {
			return KeyValue{}, nil, err
		}
	}
	var nextWALSeq uint64
	if s.wal != nil {
		if err := s.wal.Append(wal.Record{Op: wal.OpPut, Key: key, Value: value}); err != nil {
			return KeyValue{}, nil, err
		}
		nextWALSeq = s.walSeq + 1
	}

	kv, prev, err := s.applyPutWithLeaseLocked(key, value, leaseID, nextWALSeq, true)
	if err != nil {
		return KeyValue{}, nil, err
	}
	if s.wal != nil {
		s.walSeq = nextWALSeq
	}
	return kv, prev, nil
}

// RangeMVCC queries keys in [key, rangeEnd) at the requested revision (or currentRev when rev <= 0)
// by locating revision pointers in the in-memory B-tree and fetching values from the on-disk B+ tree.
func (s *Store) RangeMVCC(key, rangeEnd string, rev int64) ([]KeyValue, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if rev > s.currentRev {
		return nil, 0, ErrFutureRev
	}
	if rev > 0 && rev < s.compactRev {
		return nil, 0, ErrCompacted
	}

	targetRev := rev
	if targetRev <= 0 {
		targetRev = s.currentRev
	}

	revKeys := s.index.Range(key, rangeEnd, targetRev)
	if len(revKeys) == 0 {
		return nil, s.currentRev, nil
	}

	kvs := make([]KeyValue, 0, len(revKeys))
	for _, rk := range revKeys {
		kv, ok, err := s.getKVLocked(rk)
		if err != nil {
			return nil, 0, err
		}
		if ok {
			kvs = append(kvs, kv)
		}
	}
	return kvs, s.currentRev, nil
}

// DeleteRangeMVCC deletes all currently live keys in [key, rangeEnd), advancing the global revision
// only when at least one key is deleted.
func (s *Store) DeleteRangeMVCC(key, rangeEnd string) ([]KeyValue, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, 0, ErrClosed
	}

	liveKeys := s.index.LiveInRange(key, rangeEnd)
	if len(liveKeys) == 0 {
		return nil, s.currentRev, nil
	}

	live, err := s.loadKVsLocked(liveKeys)
	if err != nil {
		return nil, 0, err
	}

	var nextWALSeq uint64
	if s.wal != nil {
		if err := s.wal.Append(wal.Record{Op: wal.OpDeleteRange, Key: key, RangeEnd: rangeEnd}); err != nil {
			return nil, 0, err
		}
		nextWALSeq = s.walSeq + 1
	}

	deleted, rev, err := s.commitDeleteLocked(live, nextWALSeq, true)
	if err != nil {
		return nil, 0, err
	}
	if s.wal != nil {
		s.walSeq = nextWALSeq
	}
	return deleted, rev, nil
}

// GrantLease creates a lease with the given ID (auto-assigned when id == 0) and TTL in seconds.
func (s *Store) GrantLease(id, ttl int64) (lease.LeaseInfo, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return lease.LeaseInfo{}, 0, ErrClosed
	}
	info, err := s.lessor.Grant(id, ttl)
	if err != nil {
		return lease.LeaseInfo{}, 0, err
	}
	return info, s.currentRev, nil
}

// RevokeLease revokes the lease and atomically deletes all attached keys in a single MVCC revision.
func (s *Store) RevokeLease(id int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return 0, ErrClosed
	}
	keys, err := s.lessor.Revoke(id)
	if err != nil {
		return 0, err
	}

	var live []KeyValue
	for _, k := range keys {
		if rk, ok := s.index.LastLive(k); ok {
			kv, found, err := s.getKVLocked(rk)
			if err != nil {
				return 0, err
			}
			if found {
				live = append(live, kv)
			}
		}
	}
	if len(live) == 0 {
		return s.currentRev, nil
	}

	var nextWALSeq uint64
	if s.wal != nil {
		for _, kv := range live {
			if err := s.wal.Append(wal.Record{Op: wal.OpDelete, Key: kv.Key}); err != nil {
				return 0, err
			}
		}
		nextWALSeq = s.walSeq + uint64(len(live))
	}

	_, rev, err := s.commitDeleteLocked(live, nextWALSeq, true)
	if err != nil {
		return 0, err
	}
	if s.wal != nil {
		s.walSeq = nextWALSeq
	}
	return rev, nil
}

// RenewLease refreshes the TTL of lease id.
func (s *Store) RenewLease(id int64) (int64, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return 0, 0, ErrClosed
	}
	ttl, err := s.lessor.Renew(id)
	if err != nil {
		return 0, 0, err
	}
	return ttl, s.currentRev, nil
}

// LeaseTimeToLive returns lease metadata and optionally attached keys.
func (s *Store) LeaseTimeToLive(id int64, includeKeys bool) (lease.LeaseInfo, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return lease.LeaseInfo{}, 0, ErrClosed
	}
	info, err := s.lessor.TimeToLive(id, includeKeys)
	if err != nil {
		return lease.LeaseInfo{}, 0, err
	}
	return info, s.currentRev, nil
}

// Compact discards version history older than rev from both the in-memory B-tree index
// and the on-disk B+ tree while preserving the state visible at rev.
func (s *Store) Compact(rev int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return 0, ErrClosed
	}
	if rev <= s.compactRev {
		return 0, ErrCompacted
	}
	if rev > s.currentRev {
		return 0, ErrFutureRev
	}

	keep := s.index.Compact(rev)

	var toDelete []backend.RevKey
	endKey := backend.RevKey{Main: uint64(rev) + 1, Sub: 0}
	if err := s.db.Scan(backend.RevKey{}, endKey, func(rk backend.RevKey, _ []byte) bool {
		if _, ok := keep[rk]; !ok {
			toDelete = append(toDelete, rk)
		}
		return true
	}); err != nil {
		return 0, err
	}

	if err := s.db.Update(func(tx *backend.Tx) error {
		for _, rk := range toDelete {
			if _, err := tx.Delete(rk); err != nil {
				return err
			}
		}
		tx.SetCompactRev(rev)
		return nil
	}); err != nil {
		return 0, err
	}

	s.compactRev = rev
	return s.currentRev, nil
}

// Close cancels all active watchers, stops the lessor, and closes the B+ tree and WAL.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	watchers := make([]*Watcher, 0, len(s.watchers))
	for _, w := range s.watchers {
		watchers = append(watchers, w)
	}
	clear(s.watchers)
	w := s.wal
	l := s.lessor
	db := s.db
	s.mu.Unlock()

	for _, watcher := range watchers {
		watcher.closeInternal()
	}
	if l != nil {
		l.Close()
	}

	var closeErr error
	if db != nil {
		if err := db.Close(); err != nil {
			closeErr = err
		}
	}
	if w != nil {
		if err := w.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	return closeErr
}

// --- store.Store interface implementation ---

func (s *Store) Get(key string) (string, bool) {
	kvs, _, err := s.RangeMVCC(key, "", 0)
	if err != nil || len(kvs) == 0 {
		return "", false
	}
	return kvs[0].Value, true
}

func (s *Store) Put(key, value string) error {
	_, _, err := s.PutMVCC(key, value)
	return err
}

func (s *Store) PutWithPrev(key, value string) (string, bool, error) {
	_, prev, err := s.PutMVCC(key, value)
	if err != nil {
		return "", false, err
	}
	if prev == nil {
		return "", false, nil
	}
	return prev.Value, true, nil
}

func (s *Store) Delete(key string) (bool, error) {
	deleted, _, err := s.DeleteRangeMVCC(key, "")
	if err != nil {
		return false, err
	}
	return len(deleted) > 0, nil
}

func (s *Store) Prefix(prefix string) map[string]string {
	key, end := "\x00", "\x00"
	if prefix != "" {
		key, end = prefix, store.PrefixRangeEnd(prefix)
	}
	kvs, _, err := s.RangeMVCC(key, end, 0)
	if err != nil {
		return map[string]string{}
	}
	res := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		res[kv.Key] = kv.Value
	}
	return res
}

func (s *Store) Range(key, rangeEnd string) []store.Entry {
	kvs, _, err := s.RangeMVCC(key, rangeEnd, 0)
	if err != nil || len(kvs) == 0 {
		return nil
	}
	entries := make([]store.Entry, len(kvs))
	for i, kv := range kvs {
		entries[i] = store.Entry{Key: kv.Key, Value: kv.Value}
	}
	return entries
}

func (s *Store) DeleteRange(key, rangeEnd string) ([]store.Entry, error) {
	deleted, _, err := s.DeleteRangeMVCC(key, rangeEnd)
	if err != nil || len(deleted) == 0 {
		return nil, err
	}
	entries := make([]store.Entry, len(deleted))
	for i, kv := range deleted {
		entries[i] = store.Entry{Key: kv.Key, Value: kv.Value}
	}
	return entries, nil
}

// --- internal helpers (caller holds s.mu) ---

func (s *Store) getKVLocked(rk backend.RevKey) (KeyValue, bool, error) {
	raw, ok, err := s.db.Get(rk)
	if err != nil || !ok {
		return KeyValue{}, false, err
	}
	rec, err := decodeMVCCRecord(raw)
	if err != nil {
		return KeyValue{}, false, err
	}
	if rec.tombstone {
		return KeyValue{}, false, nil
	}
	return rec.kv, true, nil
}

func (s *Store) loadKVsLocked(revKeys []backend.RevKey) ([]KeyValue, error) {
	kvs := make([]KeyValue, 0, len(revKeys))
	for _, rk := range revKeys {
		kv, ok, err := s.getKVLocked(rk)
		if err != nil {
			return nil, err
		}
		if ok {
			kvs = append(kvs, kv)
		}
	}
	return kvs, nil
}

func (s *Store) applyPutWithLeaseLocked(key, value string, leaseID int64, walSeq uint64, notify bool) (KeyValue, *KeyValue, error) {
	rev := s.currentRev + 1
	var createRev int64 = rev
	var version int64 = 1
	var prevPtr *KeyValue

	if prevRK, ok := s.index.LastLive(key); ok {
		prevKV, found, err := s.getKVLocked(prevRK)
		if err != nil {
			return KeyValue{}, nil, err
		}
		if found {
			createRev = prevKV.CreateRevision
			version = prevKV.Version + 1
			prevCopy := prevKV
			prevPtr = &prevCopy
		}
	}

	kv := KeyValue{
		Key:            key,
		Value:          value,
		CreateRevision: createRev,
		ModRevision:    rev,
		Version:        version,
		Lease:          leaseID,
	}
	rk := backend.RevKey{Main: uint64(rev), Sub: 0}
	if err := s.db.Update(func(tx *backend.Tx) error {
		if err := tx.Put(rk, encodeMVCCRecord(mvccRecord{kv: kv})); err != nil {
			return err
		}
		if walSeq > 0 {
			tx.SetConsistentIndex(walSeq)
		}
		return nil
	}); err != nil {
		return KeyValue{}, nil, err
	}
	s.index.Put(key, rk)
	if s.lessor != nil {
		_ = s.lessor.Attach(leaseID, key)
	}
	s.currentRev = rev

	if notify {
		s.notifyWatchersLocked(rev, []Event{{Type: EventPut, KV: kv, PrevKV: prevPtr}})
	}
	return kv, prevPtr, nil
}

func (s *Store) applyDeleteRangeLocked(key, rangeEnd string, walSeq uint64, notify bool) ([]KeyValue, int64, error) {
	liveKeys := s.index.LiveInRange(key, rangeEnd)
	if len(liveKeys) == 0 {
		return nil, s.currentRev, nil
	}
	live, err := s.loadKVsLocked(liveKeys)
	if err != nil {
		return nil, 0, err
	}
	return s.commitDeleteLocked(live, walSeq, notify)
}

func (s *Store) commitDeleteLocked(live []KeyValue, walSeq uint64, notify bool) ([]KeyValue, int64, error) {
	rev := s.currentRev + 1
	deleted := make([]KeyValue, 0, len(live))
	events := make([]Event, 0, len(live))
	tombKeys := make([]backend.RevKey, len(live))

	if err := s.db.Update(func(tx *backend.Tx) error {
		for i, prev := range live {
			rk := backend.RevKey{Main: uint64(rev), Sub: uint64(i)}
			tombKeys[i] = rk
			tomb := KeyValue{
				Key:         prev.Key,
				ModRevision: rev,
			}
			if err := tx.Put(rk, encodeMVCCRecord(mvccRecord{kv: tomb, tombstone: true})); err != nil {
				return err
			}
		}
		if walSeq > 0 {
			tx.SetConsistentIndex(walSeq)
		}
		return nil
	}); err != nil {
		return nil, 0, err
	}

	for i, prev := range live {
		s.index.Tombstone(prev.Key, tombKeys[i])
		if s.lessor != nil {
			s.lessor.Detach(prev.Key)
		}
		prevCopy := prev
		deleted = append(deleted, prevCopy)
		events = append(events, Event{
			Type: EventDelete,
			KV: KeyValue{
				Key:         prev.Key,
				ModRevision: rev,
			},
			PrevKV: &prevCopy,
		})
	}

	s.currentRev = rev
	if notify {
		s.notifyWatchersLocked(rev, events)
	}
	return deleted, rev, nil
}

func encodeMVCCRecord(rec mvccRecord) []byte {
	buf := make([]byte, mvccRecordHdrBytes+len(rec.kv.Key)+len(rec.kv.Value))
	if rec.tombstone {
		buf[0] = 1
	}
	binary.LittleEndian.PutUint64(buf[1:9], uint64(rec.kv.CreateRevision))
	binary.LittleEndian.PutUint64(buf[9:17], uint64(rec.kv.ModRevision))
	binary.LittleEndian.PutUint64(buf[17:25], uint64(rec.kv.Version))
	binary.LittleEndian.PutUint64(buf[25:33], uint64(rec.kv.Lease))
	binary.LittleEndian.PutUint32(buf[33:37], uint32(len(rec.kv.Key)))
	binary.LittleEndian.PutUint32(buf[37:41], uint32(len(rec.kv.Value)))

	off := mvccRecordHdrBytes
	copy(buf[off:off+len(rec.kv.Key)], rec.kv.Key)
	off += len(rec.kv.Key)
	copy(buf[off:], rec.kv.Value)
	return buf
}

func decodeMVCCRecord(buf []byte) (mvccRecord, error) {
	if len(buf) < mvccRecordHdrBytes {
		return mvccRecord{}, errors.New("mvcc: corrupt backend record header")
	}
	tombstone := buf[0] == 1
	createRev := int64(binary.LittleEndian.Uint64(buf[1:9]))
	modRev := int64(binary.LittleEndian.Uint64(buf[9:17]))
	version := int64(binary.LittleEndian.Uint64(buf[17:25]))
	leaseID := int64(binary.LittleEndian.Uint64(buf[25:33]))
	keyLen := int(binary.LittleEndian.Uint32(buf[33:37]))
	valLen := int(binary.LittleEndian.Uint32(buf[37:41]))
	if mvccRecordHdrBytes+keyLen+valLen != len(buf) {
		return mvccRecord{}, errors.New("mvcc: corrupt backend record length")
	}

	off := mvccRecordHdrBytes
	key := string(buf[off : off+keyLen])
	off += keyLen
	val := string(buf[off : off+valLen])

	return mvccRecord{
		kv: KeyValue{
			Key:            key,
			Value:          val,
			CreateRevision: createRev,
			ModRevision:    modRev,
			Version:        version,
			Lease:          leaseID,
		},
		tombstone: tombstone,
	}, nil
}

func inRange(k, key, rangeEnd string) bool {
	if rangeEnd == "" {
		return k == key
	}
	if rangeEnd == "\x00" {
		if key == "\x00" {
			return true
		}
		return k >= key
	}
	return k >= key && k < rangeEnd
}
