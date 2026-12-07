package raftnode

import (
	"context"
	"net"
	"testing"
	"time"

	"mini-db/mvcc"
	"mini-db/store"
)

func startThreeNodeCluster(t *testing.T, dirs []string) ([]*RaftStore, map[uint64]string) {
	t.Helper()

	listeners := make(map[uint64]net.Listener, 3)
	peers := make(map[uint64]string, 3)
	for _, id := range []uint64{1, 2, 3} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, l := range listeners {
				_ = l.Close()
			}
			t.Fatalf("listen node %d: %v", id, err)
		}
		listeners[id] = lis
		peers[id] = lis.Addr().String()
	}

	nodes := make([]*RaftStore, 3)
	for i, id := range []uint64{1, 2, 3} {
		var dir string
		if len(dirs) == 3 {
			dir = dirs[i]
		}
		rs, err := NewRaftStore(Config{
			ClusterID:     100,
			ID:            id,
			PeerListener:  listeners[id],
			Peers:         peers,
			DataDir:       dir,
			Sync:          false,
			TickInterval:  20 * time.Millisecond,
			ElectionTick:  10,
			HeartbeatTick: 1,
		})
		if err != nil {
			for j := range i {
				_ = nodes[j].Close()
			}
			t.Fatalf("NewRaftStore node %d: %v", id, err)
		}
		nodes[i] = rs
	}

	return nodes, peers
}

func waitClusterLeader(t *testing.T, nodes []*RaftStore) *RaftStore {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var leaderID uint64
	for _, n := range nodes {
		lid, err := n.WaitLeader(ctx)
		if err != nil {
			t.Fatalf("node %d WaitLeader failed: %v", n.MemberID(), err)
		}
		if leaderID == 0 {
			leaderID = lid
		}
	}
	for _, n := range nodes {
		if n.IsLeader() {
			return n
		}
	}
	// If WaitLeader saw a leader right as leadership settled, find matching node.
	for _, n := range nodes {
		if n.MemberID() == leaderID {
			return n
		}
	}
	t.Fatalf("leader %d not found among nodes", leaderID)
	return nil
}

func waitForKey(t *testing.T, s *RaftStore, key, wantVal string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if got, ok := s.Get(key); ok && got == wantVal {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	got, ok := s.Get(key)
	t.Fatalf("node %d Get(%q) = (%q, %v), want (%q, true)", s.MemberID(), key, got, ok, wantVal)
}

func TestParsePeers(t *testing.T) {
	peers, err := ParsePeers("1=127.0.0.1:2380, 2=127.0.0.1:2381,3=127.0.0.1:2382")
	if err != nil {
		t.Fatalf("ParsePeers valid failed: %v", err)
	}
	if len(peers) != 3 || peers[1] != "127.0.0.1:2380" || peers[3] != "127.0.0.1:2382" {
		t.Fatalf("unexpected peers: %v", peers)
	}

	for _, bad := range []string{"", "0=127.0.0.1:1", "1=", "1=a,1=b", "abc=127.0.0.1:1"} {
		if _, err := ParsePeers(bad); err == nil {
			t.Fatalf("expected ParsePeers(%q) to fail", bad)
		}
	}
}

func TestThreeNodeClusterWriteAndReplicate(t *testing.T) {
	nodes, _ := startThreeNodeCluster(t, nil)
	defer func() {
		for _, n := range nodes {
			_ = n.Close()
		}
	}()

	leader := waitClusterLeader(t, nodes)
	var follower *RaftStore
	for _, n := range nodes {
		if !n.IsLeader() {
			follower = n
			break
		}
	}
	if follower == nil {
		t.Fatal("expected at least one follower")
	}

	// Watch on follower receives events replicated from leader & follower writes.
	w, _ := follower.Watch("app/", store.PrefixRangeEnd("app/"), 0, true)
	defer w.Cancel()

	// 1. Write on leader -> replicated to all 3 nodes.
	kv1, _, err := leader.PutMVCC("app/leader", "from-leader")
	if err != nil {
		t.Fatalf("leader PutMVCC failed: %v", err)
	}
	for _, n := range nodes {
		waitForKey(t, n, "app/leader", "from-leader")
	}

	// 2. Write on follower (forwarded by Raft to leader) -> replicated to all 3 nodes.
	kv2, _, err := follower.PutMVCC("app/follower", "from-follower")
	if err != nil {
		t.Fatalf("follower PutMVCC failed: %v", err)
	}
	if kv2.ModRevision <= kv1.ModRevision {
		t.Fatalf("expected strictly increasing revision: kv1=%d kv2=%d", kv1.ModRevision, kv2.ModRevision)
	}
	for _, n := range nodes {
		waitForKey(t, n, "app/follower", "from-follower")
	}

	// 3. Delete on leader -> follower Watch receives PUT, PUT, DELETE.
	if _, _, err := leader.DeleteRangeMVCC("app/leader", ""); err != nil {
		t.Fatalf("leader DeleteRangeMVCC failed: %v", err)
	}

	wantOps := []mvcc.EventType{mvcc.EventPut, mvcc.EventPut, mvcc.EventDelete}
	for i, wantOp := range wantOps {
		select {
		case batch := <-w.Chan():
			if len(batch.Events) != 1 || batch.Events[0].Type != wantOp {
				t.Fatalf("watch event %d = %+v, want op %v", i, batch, wantOp)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for watch event %d", i)
		}
	}
}

func TestThreeNodeClusterLeaderFailover(t *testing.T) {
	nodes, _ := startThreeNodeCluster(t, nil)
	defer func() {
		for _, n := range nodes {
			_ = n.Close()
		}
	}()

	oldLeader := waitClusterLeader(t, nodes)
	if err := oldLeader.Put("before-kill", "ok"); err != nil {
		t.Fatalf("Put before kill failed: %v", err)
	}

	var survivors []*RaftStore
	for _, n := range nodes {
		waitForKey(t, n, "before-kill", "ok")
		if n.MemberID() != oldLeader.MemberID() {
			survivors = append(survivors, n)
		}
	}

	// Kill the leader; remaining 2/3 quorum must elect a new leader.
	if err := oldLeader.Close(); err != nil {
		t.Fatalf("close oldLeader failed: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	var newLeaderID uint64
	for time.Now().Before(deadline) {
		lid := survivors[0].LeaderID()
		if lid != 0 && lid != oldLeader.MemberID() {
			newLeaderID = lid
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeaderID == 0 {
		t.Fatalf("survivors failed to elect a new leader after killing %d", oldLeader.MemberID())
	}

	// Propose write on a surviving node (retry briefly in case leader step just settled).
	var writeErr error
	for range 10 {
		writeErr = survivors[0].Put("after-kill", "survived")
		if writeErr == nil {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if writeErr != nil {
		t.Fatalf("Put after failover failed: %v", writeErr)
	}

	for _, n := range survivors {
		waitForKey(t, n, "before-kill", "ok")
		waitForKey(t, n, "after-kill", "survived")
	}
}

func TestThreeNodeClusterNodeRestartAndCatchUp(t *testing.T) {
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	nodes, peers := startThreeNodeCluster(t, dirs)
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Close()
			}
		}
	}()

	leader := waitClusterLeader(t, nodes)
	var followerIdx int
	for i, n := range nodes {
		if n.MemberID() != leader.MemberID() {
			followerIdx = i
			break
		}
	}
	follower := nodes[followerIdx]
	followerID := follower.MemberID()
	followerAddr := peers[followerID]

	if err := leader.Put("k1", "v1"); err != nil {
		t.Fatalf("Put k1 failed: %v", err)
	}
	for _, n := range nodes {
		waitForKey(t, n, "k1", "v1")
	}

	// Stop the follower node while keeping its WAL directory.
	if err := follower.Close(); err != nil {
		t.Fatalf("Close follower failed: %v", err)
	}
	nodes[followerIdx] = nil

	// Advance cluster log while follower is down.
	if err := leader.Put("k2", "v2"); err != nil {
		t.Fatalf("Put k2 failed: %v", err)
	}

	// Restart the follower with its saved DataDir and PeerAddr.
	restarted, err := NewRaftStore(Config{
		ClusterID:     100,
		ID:            followerID,
		PeerAddr:      followerAddr,
		Peers:         peers,
		DataDir:       dirs[followerIdx],
		Sync:          false,
		TickInterval:  20 * time.Millisecond,
		ElectionTick:  10,
		HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("restart follower failed: %v", err)
	}
	nodes[followerIdx] = restarted

	waitForKey(t, restarted, "k1", "v1")
	waitForKey(t, restarted, "k2", "v2")
}

func TestThreeNodeClusterLinearizableReadIndex(t *testing.T) {
	nodes, _ := startThreeNodeCluster(t, nil)
	defer func() {
		for _, n := range nodes {
			_ = n.Close()
		}
	}()

	leader := waitClusterLeader(t, nodes)
	var followers []*RaftStore
	for _, n := range nodes {
		if n.MemberID() != leader.MemberID() {
			followers = append(followers, n)
		}
	}
	if len(followers) != 2 {
		t.Fatalf("expected 2 followers, got %d", len(followers))
	}
	follower := followers[0]

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// Write on leader and immediately do a linearizable ReadIndex read on follower with ZERO sleep.
	if _, _, err := leader.PutMVCCContext(ctx, "lin/k", "v1"); err != nil {
		t.Fatalf("leader Put v1 failed: %v", err)
	}
	kvs, _, err := follower.RangeMVCCContext(ctx, "lin/k", "", 0, false)
	if err != nil || len(kvs) != 1 || kvs[0].Value != "v1" {
		t.Fatalf("immediate follower linearizable read = (%+v, %v), want v1", kvs, err)
	}

	// Update on leader and immediately read on follower again.
	if _, _, err := leader.PutMVCCContext(ctx, "lin/k", "v2"); err != nil {
		t.Fatalf("leader Put v2 failed: %v", err)
	}
	kvs, _, err = follower.RangeMVCCContext(ctx, "lin/k", "", 0, false)
	if err != nil || len(kvs) != 1 || kvs[0].Value != "v2" {
		t.Fatalf("immediate follower linearizable read v2 = (%+v, %v), want v2", kvs, err)
	}

	// Stop quorum (2 nodes); linearizable read on lone survivor must fail/timeout,
	// while serializable local read still returns the locally applied value.
	_ = leader.Close()
	_ = followers[1].Close()

	shortCtx, shortCancel := context.WithTimeout(context.Background(), 350*time.Millisecond)
	defer shortCancel()
	if _, _, err := follower.RangeMVCCContext(shortCtx, "lin/k", "", 0, false); err == nil {
		t.Fatal("expected linearizable read without quorum to fail")
	}

	localKVs, _, err := follower.RangeMVCCContext(ctx, "lin/k", "", 0, true)
	if err != nil || len(localKVs) != 1 || localKVs[0].Value != "v2" {
		t.Fatalf("serializable local read = (%+v, %v), want v2", localKVs, err)
	}
}

func TestThreeNodeClusterLeaseExpiration(t *testing.T) {
	nodes, _ := startThreeNodeCluster(t, nil)
	defer func() {
		for _, n := range nodes {
			_ = n.Close()
		}
	}()

	leader := waitClusterLeader(t, nodes)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	info, _, err := leader.GrantLeaseContext(ctx, 0, 1)
	if err != nil || info.ID <= 0 {
		t.Fatalf("GrantLeaseContext failed: (%+v, %v)", info, err)
	}

	kv, _, err := leader.PutWithLeaseContext(ctx, "ephemeral/1", "temp", info.ID)
	if err != nil || kv.Lease != info.ID {
		t.Fatalf("PutWithLeaseContext = (%+v, %v), want lease=%d", kv, err, info.ID)
	}

	// All 3 nodes must observe ephemeral/1 with its attached lease.
	for _, n := range nodes {
		kvs, _, err := n.RangeMVCCContext(ctx, "ephemeral/1", "", 0, false)
		if err != nil || len(kvs) != 1 || kvs[0].Lease != info.ID {
			t.Fatalf("node %d initial ephemeral/1 = (%+v, %v)", n.MemberID(), kvs, err)
		}
	}

	// Wait for leader's lessor to expire the 1s lease and replicate revocation to all 3 nodes.
	deadline := time.Now().Add(3500 * time.Millisecond)
	for _, n := range nodes {
		for {
			kvs, _, err := n.RangeMVCCContext(ctx, "ephemeral/1", "", 0, true)
			if err == nil && len(kvs) == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d still has ephemeral/1 after lease expiration: %+v", n.MemberID(), kvs)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}
