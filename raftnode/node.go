package raftnode

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mini-db/lease"
	"mini-db/mvcc"
	"mini-db/raft"
	"mini-db/store"
)

var (
	ErrNoLeader = errors.New("raftnode: no leader elected")
	ErrStopped  = errors.New("raftnode: node stopped")
)

const (
	defaultProposeTimeout = 5 * time.Second
	readIndexRetryPeriod  = 100 * time.Millisecond
)

// Config configures a Raft-backed mini-db node.
type Config struct {
	ClusterID     uint64            // defaults to 1
	ID            uint64            // required, must be present in Peers
	PeerAddr      string            // defaults to Peers[ID]
	PeerListener  net.Listener      // optional pre-bound listener (useful in tests)
	Peers         map[uint64]string // nodeID -> host:port
	DataDir       string            // optional Raft WAL & B+ tree directory (empty = memory-only)
	Sync          bool              // fsync Raft WAL & B+ tree on Save
	TickInterval  time.Duration     // default 50ms
	ElectionTick  int               // default 10
	HeartbeatTick int               // default 1
}

type command struct {
	ID       uint64 `json:"id"`
	Op       string `json:"op"` // "put", "delete_range", "compact", "lease_grant", "lease_revoke", "lease_renew"
	Key      string `json:"key,omitempty"`
	Value    string `json:"value,omitempty"`
	RangeEnd string `json:"range_end,omitempty"`
	Revision int64  `json:"revision,omitempty"`
	LeaseID  int64  `json:"lease_id,omitempty"`
	TTL      int64  `json:"ttl,omitempty"`
}

type applyResult struct {
	kv        mvcc.KeyValue
	prevKV    *mvcc.KeyValue
	deleted   []mvcc.KeyValue
	leaseInfo lease.LeaseInfo
	ttl       int64
	rev       int64
	err       error
}

type appliedWaiter struct {
	index uint64
	ch    chan struct{}
}

// RaftStore replicates KV/MVCC and Lease mutations through mini-db's self-written Raft engine
// before applying them to the local mvcc.Store, supports linearizable ReadIndex reads,
// and serves Watch streams locally.
type RaftStore struct {
	cfg       Config
	rn        *raft.Node
	rwal      *raftWAL
	transport *peerTransport
	mvcc      *mvcc.Store

	leaderID     atomic.Uint64
	raftTerm     atomic.Uint64
	appliedIndex atomic.Uint64
	propSeq      atomic.Uint64
	readSeq      atomic.Uint64

	waitersMu sync.Mutex
	waiters   map[uint64]chan applyResult

	readWaitersMu sync.Mutex
	readWaiters   map[uint64]chan uint64

	appliedWaitersMu sync.Mutex
	appliedWaiters   []appliedWaiter

	stopCh    chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	stopped   atomic.Bool
}

// ParsePeers parses a comma-separated peer specification like "1=127.0.0.1:2380,2=127.0.0.1:2381".
func ParsePeers(spec string) (map[uint64]string, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, errors.New("raftnode: peers spec must not be empty")
	}

	peers := make(map[uint64]string)
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		idStr, addr, ok := strings.Cut(part, "=")
		if !ok || strings.TrimSpace(addr) == "" {
			return nil, fmt.Errorf("raftnode: invalid peer entry %q (expected id=host:port)", part)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(idStr), 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("raftnode: invalid peer id in %q", part)
		}
		addr = strings.TrimSpace(addr)
		if _, dup := peers[id]; dup {
			return nil, fmt.Errorf("raftnode: duplicate peer id %d", id)
		}
		peers[id] = addr
	}
	if len(peers) == 0 {
		return nil, errors.New("raftnode: no valid peers parsed")
	}
	return peers, nil
}

// NewRaftStore initializes Raft state (replaying Raft WAL if present), starts the HTTP peer
// transport, and launches the Raft Ready/Apply event loop.
func NewRaftStore(cfg Config) (*RaftStore, error) {
	if cfg.ID == 0 {
		return nil, errors.New("raftnode: node ID must be > 0")
	}
	if len(cfg.Peers) == 0 {
		return nil, errors.New("raftnode: Peers must not be empty")
	}
	if cfg.Peers[cfg.ID] == "" {
		return nil, fmt.Errorf("raftnode: Peers missing address for self ID %d", cfg.ID)
	}

	if cfg.ClusterID == 0 {
		cfg.ClusterID = 1
	}
	if cfg.PeerAddr == "" {
		cfg.PeerAddr = cfg.Peers[cfg.ID]
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 50 * time.Millisecond
	}
	if cfg.ElectionTick <= 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick <= 0 {
		cfg.HeartbeatTick = 1
	}
	cfg.Peers = maps.Clone(cfg.Peers)

	dbPath := ""
	if cfg.DataDir != "" {
		dbPath = filepath.Join(cfg.DataDir, "mvcc.db")
	}
	mvccStore, err := mvcc.NewStoreWithBackend(dbPath, cfg.Sync)
	if err != nil {
		return nil, err
	}

	var rwal *raftWAL
	var hs *raft.HardState
	var ents []raft.Entry

	if cfg.DataDir != "" {
		rwal, hs, ents, err = openRaftWAL(cfg.DataDir, cfg.Sync)
		if err != nil {
			_ = mvccStore.Close()
			return nil, err
		}
	}

	peerIDs := make([]uint64, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		peerIDs = append(peerIDs, id)
	}
	slices.Sort(peerIDs)

	rn, err := raft.StartNode(raft.Config{
		ID:            cfg.ID,
		Peers:         peerIDs,
		ElectionTick:  cfg.ElectionTick,
		HeartbeatTick: cfg.HeartbeatTick,
		CheckQuorum:   true,
		PreVote:       true,
		HardState:     hs,
		Entries:       ents,
	})
	if err != nil {
		if rwal != nil {
			_ = rwal.Close()
		}
		_ = mvccStore.Close()
		return nil, err
	}

	rs := &RaftStore{
		cfg:         cfg,
		rn:          rn,
		rwal:        rwal,
		mvcc:        mvccStore,
		waiters:     make(map[uint64]chan applyResult),
		readWaiters: make(map[uint64]chan uint64),
		stopCh:      make(chan struct{}),
		done:        make(chan struct{}),
	}
	if !raft.IsEmptyHardState(hs) {
		rs.raftTerm.Store(hs.Term)
	}

	mvccStore.ConfigureExternalLessor(func(id int64) {
		if !rs.IsLeader() || rs.stopped.Load() {
			return
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, _ = rs.RevokeLeaseContext(ctx, id)
		}()
	})

	rs.transport = newPeerTransport(
		cfg.ID,
		cfg.Peers,
		func(ctx context.Context, msg raft.Message) error {
			return rs.rn.Step(ctx, msg)
		},
	)
	if err := rs.transport.Start(cfg.PeerListener, cfg.PeerAddr); err != nil {
		rn.Stop()
		if rwal != nil {
			_ = rwal.Close()
		}
		_ = mvccStore.Close()
		return nil, err
	}

	go rs.run()
	return rs, nil
}

func (s *RaftStore) run() {
	defer close(s.done)
	defer s.failAllWaiters(ErrStopped)
	defer s.rn.Stop()

	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.rn.Tick()
		case rd := <-s.rn.Ready():
			if rd.SoftState != nil {
				s.leaderID.Store(rd.SoftState.Lead)
				if rd.SoftState.RaftState == raft.StateLeader {
					s.mvcc.PromoteLessor()
				} else {
					s.mvcc.DemoteLessor()
				}
			}
			if !raft.IsEmptyHardState(rd.HardState) {
				s.raftTerm.Store(rd.HardState.Term)
			}

			if s.rwal != nil {
				if err := s.rwal.Save(rd.HardState, rd.Entries); err != nil {
					s.failAllWaiters(err)
					return
				}
			}

			s.transport.Send(rd.Messages)

			for _, rs := range rd.ReadStates {
				if len(rs.RequestCtx) == 8 {
					reqID := binary.BigEndian.Uint64(rs.RequestCtx)
					s.resolveReadWaiter(reqID, rs.Index)
				}
			}

			for _, ent := range rd.CommittedEntries {
				s.applyEntry(ent)
			}

			s.rn.Advance()
		}
	}
}

func (s *RaftStore) applyEntry(ent raft.Entry) {
	if ent.Index > s.mvcc.ConsistentIndex() && len(ent.Data) > 0 {
		var cmd command
		if err := json.Unmarshal(ent.Data, &cmd); err == nil {
			res := s.executeCommand(cmd)
			_ = s.mvcc.SetConsistentIndex(ent.Index)
			s.resolveWaiter(cmd.ID, res)
		}
	}
	s.appliedIndex.Store(ent.Index)
	s.notifyApplied(ent.Index)
}

func (s *RaftStore) executeCommand(cmd command) applyResult {
	switch cmd.Op {
	case "put":
		kv, prev, err := s.mvcc.PutWithLease(cmd.Key, cmd.Value, cmd.LeaseID)
		return applyResult{kv: kv, prevKV: prev, rev: kv.ModRevision, err: err}
	case "delete_range":
		deleted, rev, err := s.mvcc.DeleteRangeMVCC(cmd.Key, cmd.RangeEnd)
		return applyResult{deleted: deleted, rev: rev, err: err}
	case "compact":
		rev, err := s.mvcc.Compact(cmd.Revision)
		return applyResult{rev: rev, err: err}
	case "lease_grant":
		info, rev, err := s.mvcc.GrantLease(cmd.LeaseID, cmd.TTL)
		return applyResult{leaseInfo: info, rev: rev, err: err}
	case "lease_revoke":
		rev, err := s.mvcc.RevokeLease(cmd.LeaseID)
		return applyResult{rev: rev, err: err}
	case "lease_renew":
		ttl, rev, err := s.mvcc.RenewLease(cmd.LeaseID)
		return applyResult{ttl: ttl, rev: rev, err: err}
	default:
		return applyResult{err: fmt.Errorf("raftnode: unknown command op %q", cmd.Op)}
	}
}

func (s *RaftStore) resolveWaiter(id uint64, res applyResult) {
	if id == 0 {
		return
	}
	s.waitersMu.Lock()
	ch, ok := s.waiters[id]
	if ok {
		delete(s.waiters, id)
	}
	s.waitersMu.Unlock()

	if ok {
		ch <- res
	}
}

func (s *RaftStore) resolveReadWaiter(reqID, index uint64) {
	s.readWaitersMu.Lock()
	ch, ok := s.readWaiters[reqID]
	if ok {
		delete(s.readWaiters, reqID)
	}
	s.readWaitersMu.Unlock()

	if ok {
		select {
		case ch <- index:
		default:
		}
	}
}

func (s *RaftStore) notifyApplied(idx uint64) {
	s.appliedWaitersMu.Lock()
	remaining := s.appliedWaiters[:0]
	for _, w := range s.appliedWaiters {
		if w.index <= idx {
			close(w.ch)
		} else {
			remaining = append(remaining, w)
		}
	}
	s.appliedWaiters = remaining
	s.appliedWaitersMu.Unlock()
}

func (s *RaftStore) failAllWaiters(err error) {
	s.waitersMu.Lock()
	for id, ch := range s.waiters {
		ch <- applyResult{err: err}
		delete(s.waiters, id)
	}
	s.waitersMu.Unlock()

	s.readWaitersMu.Lock()
	clear(s.readWaiters)
	s.readWaitersMu.Unlock()

	s.appliedWaitersMu.Lock()
	for _, w := range s.appliedWaiters {
		close(w.ch)
	}
	s.appliedWaiters = nil
	s.appliedWaitersMu.Unlock()
}

func (s *RaftStore) propose(ctx context.Context, cmd command) (applyResult, error) {
	if s.stopped.Load() {
		return applyResult{}, ErrStopped
	}
	if s.LeaderID() == 0 {
		return applyResult{}, ErrNoLeader
	}

	cmd.ID = (s.cfg.ID << 48) | s.propSeq.Add(1)
	data, err := json.Marshal(cmd)
	if err != nil {
		return applyResult{}, err
	}

	ch := make(chan applyResult, 1)
	s.waitersMu.Lock()
	if s.stopped.Load() {
		s.waitersMu.Unlock()
		return applyResult{}, ErrStopped
	}
	s.waiters[cmd.ID] = ch
	s.waitersMu.Unlock()

	defer func() {
		s.waitersMu.Lock()
		delete(s.waiters, cmd.ID)
		s.waitersMu.Unlock()
	}()

	if err := s.rn.Propose(ctx, data); err != nil {
		if errors.Is(err, raft.ErrStopped) {
			return applyResult{}, ErrStopped
		}
		if errors.Is(err, raft.ErrProposalDropped) {
			return applyResult{}, ErrNoLeader
		}
		return applyResult{}, err
	}

	select {
	case res := <-ch:
		return res, res.err
	case <-ctx.Done():
		return applyResult{}, ctx.Err()
	case <-s.done:
		return applyResult{}, ErrStopped
	}
}

// LinearizableRead performs a Raft ReadIndex handshake and waits until the local state machine
// has applied at least the confirmed commit index, guaranteeing linearizable reads even on followers.
func (s *RaftStore) LinearizableRead(ctx context.Context) error {
	if s.stopped.Load() {
		return ErrStopped
	}
	if s.LeaderID() == 0 {
		return ErrNoLeader
	}

	reqID := s.readSeq.Add(1)
	var rctx [8]byte
	binary.BigEndian.PutUint64(rctx[:], reqID)

	ch := make(chan uint64, 1)
	s.readWaitersMu.Lock()
	if s.stopped.Load() {
		s.readWaitersMu.Unlock()
		return ErrStopped
	}
	s.readWaiters[reqID] = ch
	s.readWaitersMu.Unlock()

	defer func() {
		s.readWaitersMu.Lock()
		delete(s.readWaiters, reqID)
		s.readWaitersMu.Unlock()
	}()

	if err := s.rn.ReadIndex(ctx, rctx[:]); err != nil {
		if errors.Is(err, raft.ErrStopped) {
			return ErrStopped
		}
		return err
	}

	retry := time.NewTicker(readIndexRetryPeriod)
	defer retry.Stop()

	var readIdx uint64
	for {
		select {
		case readIdx = <-ch:
			return s.waitApplied(ctx, readIdx)
		case <-retry.C:
			if err := s.rn.ReadIndex(ctx, rctx[:]); err != nil {
				if errors.Is(err, raft.ErrStopped) {
					return ErrStopped
				}
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		case <-s.done:
			return ErrStopped
		}
	}
}

func (s *RaftStore) waitApplied(ctx context.Context, targetIdx uint64) error {
	if s.AppliedIndex() >= targetIdx {
		return nil
	}

	ch := make(chan struct{})
	s.appliedWaitersMu.Lock()
	if s.AppliedIndex() >= targetIdx {
		s.appliedWaitersMu.Unlock()
		return nil
	}
	if s.stopped.Load() {
		s.appliedWaitersMu.Unlock()
		return ErrStopped
	}
	s.appliedWaiters = append(s.appliedWaiters, appliedWaiter{index: targetIdx, ch: ch})
	s.appliedWaitersMu.Unlock()

	select {
	case <-ch:
		if s.stopped.Load() && s.AppliedIndex() < targetIdx {
			return ErrStopped
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return ErrStopped
	}
}

// --- Cluster metadata & lifecycle ---

func (s *RaftStore) ClusterID() uint64    { return s.cfg.ClusterID }
func (s *RaftStore) MemberID() uint64     { return s.cfg.ID }
func (s *RaftStore) LeaderID() uint64     { return s.leaderID.Load() }
func (s *RaftStore) RaftTerm() uint64     { return s.raftTerm.Load() }
func (s *RaftStore) IsLeader() bool       { return s.LeaderID() == s.cfg.ID }
func (s *RaftStore) AppliedIndex() uint64 { return s.appliedIndex.Load() }
func (s *RaftStore) PeerAddr() string     { return s.transport.Addr() }

// WaitLeader blocks until a Raft leader is elected or ctx expires.
func (s *RaftStore) WaitLeader(ctx context.Context) (uint64, error) {
	if lid := s.LeaderID(); lid != 0 {
		return lid, nil
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-s.done:
			return 0, ErrStopped
		case <-ticker.C:
			if lid := s.LeaderID(); lid != 0 {
				return lid, nil
			}
		}
	}
}

// Close stops the Raft node, peer transport, Raft WAL, and local MVCC store.
func (s *RaftStore) Close() error {
	var closeErr error
	s.closeOnce.Do(func() {
		s.stopped.Store(true)
		close(s.stopCh)
		<-s.done

		s.transport.Stop()
		if s.rwal != nil {
			if err := s.rwal.Close(); err != nil {
				closeErr = err
			}
		}
		if err := s.mvcc.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	})
	return closeErr
}

// --- Context-aware MVCC & Lease operations ---

func (s *RaftStore) RangeMVCCContext(ctx context.Context, key, rangeEnd string, rev int64, serializable bool) ([]mvcc.KeyValue, int64, error) {
	if !serializable {
		if err := s.LinearizableRead(ctx); err != nil {
			return nil, 0, err
		}
	}
	return s.mvcc.RangeMVCC(key, rangeEnd, rev)
}

func (s *RaftStore) PutWithLeaseContext(ctx context.Context, key, value string, leaseID int64) (mvcc.KeyValue, *mvcc.KeyValue, error) {
	res, err := s.propose(ctx, command{Op: "put", Key: key, Value: value, LeaseID: leaseID})
	if err != nil {
		return mvcc.KeyValue{}, nil, err
	}
	return res.kv, res.prevKV, nil
}

func (s *RaftStore) PutMVCCContext(ctx context.Context, key, value string) (mvcc.KeyValue, *mvcc.KeyValue, error) {
	return s.PutWithLeaseContext(ctx, key, value, 0)
}

func (s *RaftStore) DeleteRangeMVCCContext(ctx context.Context, key, rangeEnd string) ([]mvcc.KeyValue, int64, error) {
	res, err := s.propose(ctx, command{Op: "delete_range", Key: key, RangeEnd: rangeEnd})
	if err != nil {
		return nil, 0, err
	}
	return res.deleted, res.rev, nil
}

func (s *RaftStore) CompactContext(ctx context.Context, rev int64) (int64, error) {
	res, err := s.propose(ctx, command{Op: "compact", Revision: rev})
	if err != nil {
		return 0, err
	}
	return res.rev, nil
}

func (s *RaftStore) GrantLeaseContext(ctx context.Context, id, ttl int64) (lease.LeaseInfo, int64, error) {
	if ttl <= 0 {
		return lease.LeaseInfo{}, 0, lease.ErrInvalidTTL
	}
	if id == 0 {
		id = int64(((s.cfg.ID << 48) | s.propSeq.Add(1)) & 0x7fffffffffffffff)
		if id == 0 {
			id = 1
		}
	}
	res, err := s.propose(ctx, command{Op: "lease_grant", LeaseID: id, TTL: ttl})
	if err != nil {
		return lease.LeaseInfo{}, 0, err
	}
	return res.leaseInfo, res.rev, nil
}

func (s *RaftStore) RevokeLeaseContext(ctx context.Context, id int64) (int64, error) {
	res, err := s.propose(ctx, command{Op: "lease_revoke", LeaseID: id})
	if err != nil {
		return 0, err
	}
	return res.rev, nil
}

func (s *RaftStore) RenewLeaseContext(ctx context.Context, id int64) (int64, int64, error) {
	res, err := s.propose(ctx, command{Op: "lease_renew", LeaseID: id})
	if err != nil {
		return 0, 0, err
	}
	return res.ttl, res.rev, nil
}

func (s *RaftStore) LeaseTimeToLiveContext(ctx context.Context, id int64, includeKeys bool) (lease.LeaseInfo, int64, error) {
	if err := s.LinearizableRead(ctx); err != nil {
		return lease.LeaseInfo{}, 0, err
	}
	return s.mvcc.LeaseTimeToLive(id, includeKeys)
}

// --- mvccStore interface implementation ---

func (s *RaftStore) CurrentRev() int64 {
	return s.mvcc.CurrentRev()
}

func (s *RaftStore) RangeMVCC(key, rangeEnd string, rev int64) ([]mvcc.KeyValue, int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultProposeTimeout)
	defer cancel()
	return s.RangeMVCCContext(ctx, key, rangeEnd, rev, false)
}

func (s *RaftStore) PutMVCC(key, value string) (mvcc.KeyValue, *mvcc.KeyValue, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultProposeTimeout)
	defer cancel()
	return s.PutMVCCContext(ctx, key, value)
}

func (s *RaftStore) DeleteRangeMVCC(key, rangeEnd string) ([]mvcc.KeyValue, int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultProposeTimeout)
	defer cancel()
	return s.DeleteRangeMVCCContext(ctx, key, rangeEnd)
}

func (s *RaftStore) Compact(rev int64) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultProposeTimeout)
	defer cancel()
	return s.CompactContext(ctx, rev)
}

func (s *RaftStore) Watch(key, rangeEnd string, startRev int64, prevKV bool) (*mvcc.Watcher, int64) {
	return s.mvcc.Watch(key, rangeEnd, startRev, prevKV)
}

// --- store.Store interface implementation ---

func (s *RaftStore) Get(key string) (string, bool) {
	kvs, _, err := s.RangeMVCC(key, "", 0)
	if err != nil || len(kvs) == 0 {
		return "", false
	}
	return kvs[0].Value, true
}

func (s *RaftStore) Put(key, value string) error {
	_, _, err := s.PutMVCC(key, value)
	return err
}

func (s *RaftStore) PutWithPrev(key, value string) (string, bool, error) {
	_, prev, err := s.PutMVCC(key, value)
	if err != nil {
		return "", false, err
	}
	if prev == nil {
		return "", false, nil
	}
	return prev.Value, true, nil
}

func (s *RaftStore) Delete(key string) (bool, error) {
	deleted, _, err := s.DeleteRangeMVCC(key, "")
	if err != nil {
		return false, err
	}
	return len(deleted) > 0, nil
}

func (s *RaftStore) Prefix(prefix string) map[string]string {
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

func (s *RaftStore) Range(key, rangeEnd string) []store.Entry {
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

func (s *RaftStore) DeleteRange(key, rangeEnd string) ([]store.Entry, error) {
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
