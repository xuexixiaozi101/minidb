package client

import (
	"context"
	"net"
	"testing"
	"time"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	pb "mini-db/api/minidbpb"
	"mini-db/mvcc"
	"mini-db/server"
	"mini-db/store"
	"mini-db/wal"
)

func TestClientEndToEnd(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := server.NewGRPCServer(store.NewMemoryStore())
	go func() {
		_ = srv.Serve(lis)
	}()
	defer func() {
		srv.Stop()
		_ = lis.Close()
	}()

	cli, err := New(lis.Addr().String())
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx := context.Background()

	status, err := cli.Health(ctx)
	if err != nil || status != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("Health = (%v, %v), want SERVING", status, err)
	}

	if _, err := cli.Put(ctx, "svc/a", "10.0.0.1"); err != nil {
		t.Fatalf("Put svc/a: %v", err)
	}
	if _, err := cli.Put(ctx, "svc/b", "10.0.0.2"); err != nil {
		t.Fatalf("Put svc/b: %v", err)
	}

	putPrev, err := cli.Put(ctx, "svc/a", "10.0.0.9", WithPrevKV())
	if err != nil || putPrev.PrevKv == nil || string(putPrev.PrevKv.Value) != "10.0.0.1" {
		t.Fatalf("Put WithPrevKV = (%+v, %v), want prev 10.0.0.1", putPrev, err)
	}

	resp, err := cli.Get(ctx, "svc/", WithPrefix())
	if err != nil || resp.Count != 2 || len(resp.Kvs) != 2 {
		t.Fatalf("Get WithPrefix = (%+v, %v), want 2 entries", resp, err)
	}

	allResp, err := cli.Get(ctx, "", WithPrefix(), WithKeysOnly())
	if err != nil || allResp.Count != 2 || len(allResp.Kvs[0].Value) != 0 {
		t.Fatalf("Get empty prefix KeysOnly = (%+v, %v)", allResp, err)
	}

	delResp, err := cli.Delete(ctx, "svc/", WithPrefix(), WithPrevKV())
	if err != nil || delResp.Deleted != 2 || len(delResp.PrevKvs) != 2 {
		t.Fatalf("Delete WithPrefix = (%+v, %v), want deleted=2", delResp, err)
	}
}

func TestClientMVCCAndWatch(t *testing.T) {
	mvccStore, err := mvcc.NewStore(t.TempDir(), wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("mvcc.NewStore: %v", err)
	}
	defer mvccStore.Close()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := server.NewGRPCServer(mvccStore)
	go func() {
		_ = srv.Serve(lis)
	}()
	defer func() {
		srv.Stop()
		_ = lis.Close()
	}()

	cli, err := New(lis.Addr().String())
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx := context.Background()

	p1, err := cli.Put(ctx, "cfg/mode", "dev")
	if err != nil {
		t.Fatalf("Put 1: %v", err)
	}
	rev1 := p1.Header.Revision

	if _, err := cli.Put(ctx, "cfg/mode", "prod"); err != nil {
		t.Fatalf("Put 2: %v", err)
	}

	histResp, err := cli.Get(ctx, "cfg/mode", WithRev(rev1))
	if err != nil || len(histResp.Kvs) != 1 || string(histResp.Kvs[0].Value) != "dev" {
		t.Fatalf("Get WithRev(%d) = (%+v, %v), want dev", rev1, histResp, err)
	}

	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()

	wch := cli.Watch(watchCtx, "cfg/", WithPrefix(), WithPrevKV(), WithCreatedNotify())

	select {
	case ack := <-wch:
		if !ack.Created {
			t.Fatalf("expected Created ack, got %+v", ack)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch Created ack")
	}

	if _, err := cli.Put(ctx, "cfg/mode", "canary"); err != nil {
		t.Fatalf("Put 3: %v", err)
	}
	if _, err := cli.Delete(ctx, "cfg/mode"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	select {
	case evResp := <-wch:
		if len(evResp.Events) != 1 || evResp.Events[0].Type != pb.Event_PUT ||
			string(evResp.Events[0].Kv.Value) != "canary" ||
			evResp.Events[0].PrevKv == nil || string(evResp.Events[0].PrevKv.Value) != "prod" {
			t.Fatalf("unexpected PUT watch event: %+v", evResp)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for PUT watch event")
	}

	select {
	case evResp := <-wch:
		if len(evResp.Events) != 1 || evResp.Events[0].Type != pb.Event_DELETE ||
			evResp.Events[0].PrevKv == nil || string(evResp.Events[0].PrevKv.Value) != "canary" {
			t.Fatalf("unexpected DELETE watch event: %+v", evResp)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DELETE watch event")
	}

	if _, err := cli.Compact(ctx, p1.Header.Revision+1); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if _, err := cli.Get(ctx, "cfg/mode", WithRev(rev1)); err == nil {
		t.Fatal("expected compacted Get to fail")
	}
}

func TestClientLeaseAndWatchExpiration(t *testing.T) {
	mvccStore, err := mvcc.NewStore(t.TempDir(), wal.Options{Sync: true})
	if err != nil {
		t.Fatalf("mvcc.NewStore: %v", err)
	}
	defer mvccStore.Close()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := server.NewGRPCServer(mvccStore)
	go func() {
		_ = srv.Serve(lis)
	}()
	defer func() {
		srv.Stop()
		_ = lis.Close()
	}()

	cli, err := New(lis.Addr().String())
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}
	defer cli.Close()

	ctx := context.Background()

	// 1. Grant, attach, TimeToLive, KeepAliveOnce, Revoke
	g1, err := cli.Grant(ctx, 10)
	if err != nil || g1.ID <= 0 || g1.TTL != 10 {
		t.Fatalf("Grant(10) = (%+v, %v)", g1, err)
	}
	if _, err := cli.Put(ctx, "sess/u1", "active", WithLease(g1.ID)); err != nil {
		t.Fatalf("Put WithLease failed: %v", err)
	}
	ttlResp, err := cli.TimeToLive(ctx, g1.ID, true)
	if err != nil || ttlResp.GrantedTTL != 10 || len(ttlResp.Keys) != 1 || string(ttlResp.Keys[0]) != "sess/u1" {
		t.Fatalf("TimeToLive = (%+v, %v)", ttlResp, err)
	}
	if ka, err := cli.KeepAliveOnce(ctx, g1.ID); err != nil || ka.TTL != 10 {
		t.Fatalf("KeepAliveOnce = (%+v, %v)", ka, err)
	}
	if _, err := cli.Revoke(ctx, g1.ID); err != nil {
		t.Fatalf("Revoke failed: %v", err)
	}
	afterRevoke, err := cli.Get(ctx, "sess/u1", WithSerializable())
	if err != nil || len(afterRevoke.Kvs) != 0 {
		t.Fatalf("Get after Revoke = (%+v, %v), want empty", afterRevoke, err)
	}

	// 2. Auto-expiration triggers Watch DELETE event
	watchCtx, cancelWatch := context.WithCancel(ctx)
	defer cancelWatch()
	wch := cli.Watch(watchCtx, "eph/", WithPrefix())

	g2, err := cli.Grant(ctx, 1)
	if err != nil {
		t.Fatalf("Grant(1) failed: %v", err)
	}
	if _, err := cli.Put(ctx, "eph/node1", "alive", WithLease(g2.ID)); err != nil {
		t.Fatalf("Put eph/node1 failed: %v", err)
	}

	// Expect PUT then DELETE once 1s lease expires.
	select {
	case resp := <-wch:
		if len(resp.Events) != 1 || resp.Events[0].Type != pb.Event_PUT {
			t.Fatalf("expected PUT event, got %+v", resp)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for PUT event")
	}

	select {
	case resp := <-wch:
		if len(resp.Events) != 1 || resp.Events[0].Type != pb.Event_DELETE || string(resp.Events[0].Kv.Key) != "eph/node1" {
			t.Fatalf("expected DELETE event on expiry, got %+v", resp)
		}
	case <-time.After(2500 * time.Millisecond):
		t.Fatal("timed out waiting for lease expiration DELETE event")
	}
}
