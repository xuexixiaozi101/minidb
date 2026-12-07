package server

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "mini-db/api/minidbpb"
	"mini-db/mvcc"
	"mini-db/raftnode"
	"mini-db/store"
	"mini-db/wal"
)

func startTestGRPCServerWithStore(t *testing.T, s store.Store) (pb.KVClient, pb.WatchClient, healthpb.HealthClient, func()) {
	t.Helper()

	lis := bufconn.Listen(1024 * 1024)
	srv := NewGRPCServer(s)
	go func() {
		_ = srv.Serve(lis)
	}()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		srv.Stop()
		t.Fatalf("grpc.NewClient failed: %v", err)
	}

	cleanup := func() {
		_ = conn.Close()
		srv.Stop()
		_ = lis.Close()
	}
	return pb.NewKVClient(conn), pb.NewWatchClient(conn), healthpb.NewHealthClient(conn), cleanup
}

func startTestGRPCServer(t *testing.T) (pb.KVClient, healthpb.HealthClient, func()) {
	t.Helper()
	kv, _, hc, cleanup := startTestGRPCServerWithStore(t, store.NewMemoryStore())
	return kv, hc, cleanup
}

func TestGRPCKVEndpoints(t *testing.T) {
	kv, hc, cleanup := startTestGRPCServer(t)
	defer cleanup()

	ctx := context.Background()

	// 1. Health check
	hResp, err := hc.Check(ctx, &healthpb.HealthCheckRequest{Service: pb.KV_ServiceDesc.ServiceName})
	if err != nil || hResp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("Health.Check = (%v, %v), want SERVING", hResp, err)
	}

	// 2. Empty key validation
	if _, err := kv.Put(ctx, &pb.PutRequest{Value: []byte("v")}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Put empty key code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := kv.Range(ctx, &pb.RangeRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Range empty key code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := kv.DeleteRange(ctx, &pb.DeleteRangeRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("DeleteRange empty key code = %v, want InvalidArgument", status.Code(err))
	}

	// 3. Put and overwrite with prev_kv
	putResp, err := kv.Put(ctx, &pb.PutRequest{Key: []byte("app/name"), Value: []byte("mini-db"), PrevKv: true})
	if err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if putResp.Header == nil || putResp.Header.ClusterId != 1 {
		t.Fatalf("unexpected header: %+v", putResp.Header)
	}
	if putResp.PrevKv != nil {
		t.Fatalf("expected nil PrevKv on first insert, got %+v", putResp.PrevKv)
	}

	putResp2, err := kv.Put(ctx, &pb.PutRequest{Key: []byte("app/name"), Value: []byte("mini-db-v2"), PrevKv: true})
	if err != nil {
		t.Fatalf("Put overwrite failed: %v", err)
	}
	if putResp2.PrevKv == nil || string(putResp2.PrevKv.Value) != "mini-db" {
		t.Fatalf("PrevKv = %+v, want mini-db", putResp2.PrevKv)
	}

	// Put additional keys for prefix/range tests
	for _, kvPair := range [][2]string{{"app/port", "2379"}, {"app/env", "dev"}, {"other", "val"}} {
		if _, err := kv.Put(ctx, &pb.PutRequest{Key: []byte(kvPair[0]), Value: []byte(kvPair[1])}); err != nil {
			t.Fatalf("Put %s failed: %v", kvPair[0], err)
		}
	}

	// 4. Exact Range
	exactResp, err := kv.Range(ctx, &pb.RangeRequest{Key: []byte("app/name")})
	if err != nil {
		t.Fatalf("exact Range failed: %v", err)
	}
	if exactResp.Count != 1 || len(exactResp.Kvs) != 1 || string(exactResp.Kvs[0].Value) != "mini-db-v2" {
		t.Fatalf("exact Range = %+v, unexpected", exactResp)
	}

	// 5. Prefix Range with Limit + More
	prefResp, err := kv.Range(ctx, &pb.RangeRequest{
		Key:      []byte("app/"),
		RangeEnd: []byte(store.PrefixRangeEnd("app/")),
		Limit:    2,
	})
	if err != nil {
		t.Fatalf("prefix Range failed: %v", err)
	}
	if prefResp.Count != 3 || !prefResp.More || len(prefResp.Kvs) != 2 {
		t.Fatalf("prefix Range(limit=2) = count:%d more:%v len:%d", prefResp.Count, prefResp.More, len(prefResp.Kvs))
	}
	if string(prefResp.Kvs[0].Key) != "app/env" || string(prefResp.Kvs[1].Key) != "app/name" {
		t.Fatalf("unexpected sorted keys: %q, %q", prefResp.Kvs[0].Key, prefResp.Kvs[1].Key)
	}

	// 6. KeysOnly and CountOnly
	keysOnlyResp, err := kv.Range(ctx, &pb.RangeRequest{
		Key:      []byte("app/"),
		RangeEnd: []byte(store.PrefixRangeEnd("app/")),
		KeysOnly: true,
	})
	if err != nil || len(keysOnlyResp.Kvs) != 3 || len(keysOnlyResp.Kvs[0].Value) != 0 {
		t.Fatalf("keysOnly Range failed: resp=%+v err=%v", keysOnlyResp, err)
	}

	countOnlyResp, err := kv.Range(ctx, &pb.RangeRequest{
		Key:       []byte("app/"),
		RangeEnd:  []byte(store.PrefixRangeEnd("app/")),
		CountOnly: true,
	})
	if err != nil || countOnlyResp.Count != 3 || len(countOnlyResp.Kvs) != 0 {
		t.Fatalf("countOnly Range failed: resp=%+v err=%v", countOnlyResp, err)
	}

	// 7. DeleteRange with prev_kv
	delResp, err := kv.DeleteRange(ctx, &pb.DeleteRangeRequest{
		Key:      []byte("app/"),
		RangeEnd: []byte(store.PrefixRangeEnd("app/")),
		PrevKv:   true,
	})
	if err != nil {
		t.Fatalf("DeleteRange failed: %v", err)
	}
	if delResp.Deleted != 3 || len(delResp.PrevKvs) != 3 {
		t.Fatalf("DeleteRange = deleted:%d prev_kvs:%d, want 3", delResp.Deleted, len(delResp.PrevKvs))
	}

	// Confirm deleted keys are gone, while "other" remains
	afterDel, err := kv.Range(ctx, &pb.RangeRequest{Key: []byte("\x00"), RangeEnd: []byte("\x00")})
	if err != nil || afterDel.Count != 1 || string(afterDel.Kvs[0].Key) != "other" {
		t.Fatalf("after DeleteRange all keys = %+v, err=%v", afterDel, err)
	}
}

func TestGRPCWALPersistence(t *testing.T) {
	dir := t.TempDir()
	ctx := context.Background()

	// Phase 1: start WAL-backed gRPC server, mutate keys, then shut down.
	ws1, err := store.NewWALStore(dir, wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewWALStore phase 1 failed: %v", err)
	}
	kv1, _, _, cleanup1 := startTestGRPCServerWithStore(t, ws1)

	for _, pair := range [][2]string{{"cfg/host", "127.0.0.1"}, {"cfg/port", "2379"}, {"tmp/1", "x"}, {"tmp/2", "y"}} {
		if _, err := kv1.Put(ctx, &pb.PutRequest{Key: []byte(pair[0]), Value: []byte(pair[1])}); err != nil {
			cleanup1()
			_ = ws1.Close()
			t.Fatalf("Put %s failed: %v", pair[0], err)
		}
	}
	if _, err := kv1.DeleteRange(ctx, &pb.DeleteRangeRequest{
		Key:      []byte("tmp/"),
		RangeEnd: []byte(store.PrefixRangeEnd("tmp/")),
	}); err != nil {
		cleanup1()
		_ = ws1.Close()
		t.Fatalf("DeleteRange tmp/ failed: %v", err)
	}

	cleanup1()
	if err := ws1.Close(); err != nil {
		t.Fatalf("Close ws1 failed: %v", err)
	}

	// Phase 2: restart WALStore + gRPC server on the same directory and verify state.
	ws2, err := store.NewWALStore(dir, wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("NewWALStore phase 2 failed: %v", err)
	}
	defer ws2.Close()

	kv2, _, _, cleanup2 := startTestGRPCServerWithStore(t, ws2)
	defer cleanup2()

	resp, err := kv2.Range(ctx, &pb.RangeRequest{Key: []byte("\x00"), RangeEnd: []byte("\x00")})
	if err != nil {
		t.Fatalf("Range after restart failed: %v", err)
	}
	if resp.Count != 2 || len(resp.Kvs) != 2 {
		t.Fatalf("Range after restart = count:%d kvs:%+v, want 2 keys", resp.Count, resp.Kvs)
	}
	if string(resp.Kvs[0].Key) != "cfg/host" || string(resp.Kvs[0].Value) != "127.0.0.1" ||
		string(resp.Kvs[1].Key) != "cfg/port" || string(resp.Kvs[1].Value) != "2379" {
		t.Fatalf("unexpected persisted KVs: %+v", resp.Kvs)
	}
}

func TestGRPCMVCCAndWatch(t *testing.T) {
	ms, err := mvcc.NewStore(t.TempDir(), wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("mvcc.NewStore failed: %v", err)
	}
	defer ms.Close()

	kv, wc, hc, cleanup := startTestGRPCServerWithStore(t, ms)
	defer cleanup()

	ctx := context.Background()

	// Watch service health check
	hResp, err := hc.Check(ctx, &healthpb.HealthCheckRequest{Service: pb.Watch_ServiceDesc.ServiceName})
	if err != nil || hResp.Status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("Watch Health.Check = (%v, %v), want SERVING", hResp, err)
	}

	// Put twice and verify revision / version metadata + historical read
	p1, err := kv.Put(ctx, &pb.PutRequest{Key: []byte("app/env"), Value: []byte("dev")})
	if err != nil || p1.Header.Revision != 2 {
		t.Fatalf("Put 1 = (%+v, %v), want rev 2", p1, err)
	}
	p2, err := kv.Put(ctx, &pb.PutRequest{Key: []byte("app/env"), Value: []byte("prod"), PrevKv: true})
	if err != nil || p2.Header.Revision != 3 || p2.PrevKv == nil || string(p2.PrevKv.Value) != "dev" {
		t.Fatalf("Put 2 = (%+v, %v), want rev 3 prev=dev", p2, err)
	}

	cur, err := kv.Range(ctx, &pb.RangeRequest{Key: []byte("app/env")})
	if err != nil || len(cur.Kvs) != 1 || cur.Kvs[0].CreateRevision != 2 || cur.Kvs[0].ModRevision != 3 || cur.Kvs[0].Version != 2 {
		t.Fatalf("Range current = (%+v, %v)", cur, err)
	}

	hist, err := kv.Range(ctx, &pb.RangeRequest{Key: []byte("app/env"), Revision: 2})
	if err != nil || len(hist.Kvs) != 1 || string(hist.Kvs[0].Value) != "dev" {
		t.Fatalf("Range@2 = (%+v, %v), want dev", hist, err)
	}

	// Bidirectional Watch stream: create -> receive live PUT & DELETE -> cancel
	stream, err := wc.Watch(ctx)
	if err != nil {
		t.Fatalf("Watch stream failed: %v", err)
	}
	if err := stream.Send(&pb.WatchRequest{
		RequestUnion: &pb.WatchRequest_CreateRequest{
			CreateRequest: &pb.WatchCreateRequest{
				Key:      []byte("app/"),
				RangeEnd: []byte(store.PrefixRangeEnd("app/")),
				PrevKv:   true,
			},
		},
	}); err != nil {
		t.Fatalf("Watch create send failed: %v", err)
	}

	ack, err := stream.Recv()
	if err != nil || !ack.Created || ack.WatchId == 0 {
		t.Fatalf("Watch create ack = (%+v, %v), want Created=true", ack, err)
	}
	watchID := ack.WatchId

	if _, err := kv.Put(ctx, &pb.PutRequest{Key: []byte("app/env"), Value: []byte("staging")}); err != nil {
		t.Fatalf("Put 3 failed: %v", err)
	}
	ev1, err := stream.Recv()
	if err != nil || len(ev1.Events) != 1 || ev1.Events[0].Type != pb.Event_PUT ||
		string(ev1.Events[0].Kv.Value) != "staging" ||
		ev1.Events[0].PrevKv == nil || string(ev1.Events[0].PrevKv.Value) != "prod" {
		t.Fatalf("Watch PUT event = (%+v, %v)", ev1, err)
	}

	if _, err := kv.DeleteRange(ctx, &pb.DeleteRangeRequest{Key: []byte("app/env")}); err != nil {
		t.Fatalf("DeleteRange failed: %v", err)
	}
	ev2, err := stream.Recv()
	if err != nil || len(ev2.Events) != 1 || ev2.Events[0].Type != pb.Event_DELETE ||
		ev2.Events[0].PrevKv == nil || string(ev2.Events[0].PrevKv.Value) != "staging" {
		t.Fatalf("Watch DELETE event = (%+v, %v)", ev2, err)
	}

	if err := stream.Send(&pb.WatchRequest{
		RequestUnion: &pb.WatchRequest_CancelRequest{
			CancelRequest: &pb.WatchCancelRequest{WatchId: watchID},
		},
	}); err != nil {
		t.Fatalf("Watch cancel send failed: %v", err)
	}
	cancelAck, err := stream.Recv()
	if err != nil || !cancelAck.Canceled || cancelAck.WatchId != watchID {
		t.Fatalf("Watch cancel ack = (%+v, %v), want Canceled=true", cancelAck, err)
	}
	_ = stream.CloseSend()

	// Historical watch starting at rev 2 replays past events
	hStream, err := wc.Watch(ctx)
	if err != nil {
		t.Fatalf("historical Watch failed: %v", err)
	}
	if err := hStream.Send(&pb.WatchRequest{
		RequestUnion: &pb.WatchRequest_CreateRequest{
			CreateRequest: &pb.WatchCreateRequest{
				Key:           []byte("app/"),
				RangeEnd:      []byte(store.PrefixRangeEnd("app/")),
				StartRevision: 2,
			},
		},
	}); err != nil {
		t.Fatalf("hist Watch send failed: %v", err)
	}
	hAck, err := hStream.Recv()
	if err != nil || !hAck.Created {
		t.Fatalf("hist Watch ack = (%+v, %v)", hAck, err)
	}
	for _, wantRev := range []int64{2, 3, 4, 5} {
		msg, err := hStream.Recv()
		if err != nil || msg.Header.Revision != wantRev {
			t.Fatalf("hist Watch event = (%+v, %v), want rev %d", msg, err, wantRev)
		}
	}
	_ = hStream.CloseSend()

	// Compact up to rev 4 -> historical read at rev 2 returns codes.OutOfRange, compacted watch returns Canceled
	if _, err := kv.Compact(ctx, &pb.CompactionRequest{Revision: 4}); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if _, err := kv.Range(ctx, &pb.RangeRequest{Key: []byte("app/env"), Revision: 2}); status.Code(err) != codes.OutOfRange {
		t.Fatalf("Range compacted rev code = %v, want OutOfRange", status.Code(err))
	}

	cStream, err := wc.Watch(ctx)
	if err != nil {
		t.Fatalf("compacted Watch failed: %v", err)
	}
	_ = cStream.Send(&pb.WatchRequest{
		RequestUnion: &pb.WatchRequest_CreateRequest{
			CreateRequest: &pb.WatchCreateRequest{
				Key:           []byte("app/env"),
				StartRevision: 2,
			},
		},
	})
	if cAck, err := cStream.Recv(); err != nil || !cAck.Created {
		t.Fatalf("compacted Watch ack = (%+v, %v)", cAck, err)
	}
	if cResp, err := cStream.Recv(); err != nil || !cResp.Canceled || cResp.CompactRevision != 4 {
		t.Fatalf("compacted Watch resp = (%+v, %v), want Canceled=true CompactRevision=4", cResp, err)
	}
	_ = cStream.CloseSend()
}

func TestGRPCThreeNodeCluster(t *testing.T) {
	listeners := make(map[uint64]net.Listener, 3)
	peers := make(map[uint64]string, 3)
	for _, id := range []uint64{1, 2, 3} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, l := range listeners {
				_ = l.Close()
			}
			t.Fatalf("listen peer %d: %v", id, err)
		}
		listeners[id] = lis
		peers[id] = lis.Addr().String()
	}

	nodes := make([]*raftnode.RaftStore, 3)
	kvClients := make([]pb.KVClient, 3)
	cleanups := make([]func(), 3)

	for i, id := range []uint64{1, 2, 3} {
		rs, err := raftnode.NewRaftStore(raftnode.Config{
			ClusterID:     7,
			ID:            id,
			PeerListener:  listeners[id],
			Peers:         peers,
			TickInterval:  20 * time.Millisecond,
			ElectionTick:  10,
			HeartbeatTick: 1,
		})
		if err != nil {
			for j := range i {
				cleanups[j]()
				_ = nodes[j].Close()
			}
			t.Fatalf("NewRaftStore %d: %v", id, err)
		}
		nodes[i] = rs
		kv, _, _, cleanup := startTestGRPCServerWithStore(t, rs)
		kvClients[i] = kv
		cleanups[i] = cleanup
	}
	defer func() {
		for i := range 3 {
			cleanups[i]()
			_ = nodes[i].Close()
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	leaderIdx := -1
	followerIdx := -1
	for i, n := range nodes {
		if _, err := n.WaitLeader(ctx); err != nil {
			t.Fatalf("node %d WaitLeader: %v", n.MemberID(), err)
		}
		if n.IsLeader() {
			leaderIdx = i
		} else if followerIdx == -1 {
			followerIdx = i
		}
	}
	if leaderIdx == -1 || followerIdx == -1 {
		t.Fatalf("expected leader and follower, got leaderIdx=%d followerIdx=%d", leaderIdx, followerIdx)
	}

	// Put via leader gRPC endpoint
	pLeader, err := kvClients[leaderIdx].Put(ctx, &pb.PutRequest{Key: []byte("cluster/k1"), Value: []byte("v1")})
	if err != nil {
		t.Fatalf("leader gRPC Put failed: %v", err)
	}
	if pLeader.Header.ClusterId != 7 || pLeader.Header.MemberId != nodes[leaderIdx].MemberID() || pLeader.Header.RaftTerm == 0 {
		t.Fatalf("unexpected leader header: %+v", pLeader.Header)
	}

	// Put via follower gRPC endpoint (forwarded through Raft to leader)
	pFollower, err := kvClients[followerIdx].Put(ctx, &pb.PutRequest{Key: []byte("cluster/k2"), Value: []byte("v2")})
	if err != nil {
		t.Fatalf("follower gRPC Put failed: %v", err)
	}
	if pFollower.Header.MemberId != nodes[followerIdx].MemberID() || pFollower.Header.RaftTerm == 0 {
		t.Fatalf("unexpected follower header: %+v", pFollower.Header)
	}

	// Verify every node serves both keys via gRPC Range
	for i, kv := range kvClients {
		deadline := time.Now().Add(3 * time.Second)
		for {
			resp, err := kv.Range(ctx, &pb.RangeRequest{
				Key:      []byte("cluster/"),
				RangeEnd: []byte(store.PrefixRangeEnd("cluster/")),
			})
			if err == nil && resp.Count == 2 {
				if resp.Header.MemberId != nodes[i].MemberID() || resp.Header.RaftTerm == 0 {
					t.Fatalf("node %d Range header = %+v", nodes[i].MemberID(), resp.Header)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("node %d failed to replicate cluster/ keys: resp=%+v err=%v", nodes[i].MemberID(), resp, err)
			}
			time.Sleep(15 * time.Millisecond)
		}
	}
}
