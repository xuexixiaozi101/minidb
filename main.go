package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"mini-db/mvcc"
	"mini-db/raftnode"
	"mini-db/server"
	"mini-db/store"
	"mini-db/wal"
)

func main() {
	httpAddr := flag.String("addr", ":8080", "HTTP listen address (empty to disable)")
	grpcAddr := flag.String("grpc-addr", ":2379", "gRPC listen address (empty to disable)")
	dataDir := flag.String("data-dir", "./data", "WAL data directory (empty for in-memory only)")
	noSync := flag.Bool("no-sync", false, "disable fsync on WAL writes")
	nodeID := flag.Uint64("id", 0, "Raft node ID (enables Raft mode when -peers is set)")
	peerAddr := flag.String("peer-addr", "", "Raft peer HTTP listen address (defaults to address in -peers)")
	peersFlag := flag.String("peers", "", "comma-separated Raft peers, e.g. 1=127.0.0.1:2380,2=127.0.0.1:2381,3=127.0.0.1:2382")
	flag.Parse()

	var kvStore store.Store
	var closeStore func() error

	if *peersFlag != "" {
		if *nodeID == 0 {
			log.Fatal("-id must be > 0 when -peers is specified")
		}
		peers, err := raftnode.ParsePeers(*peersFlag)
		if err != nil {
			log.Fatalf("parse -peers: %v", err)
		}
		rs, err := raftnode.NewRaftStore(raftnode.Config{
			ID:       *nodeID,
			PeerAddr: *peerAddr,
			Peers:    peers,
			DataDir:  *dataDir,
			Sync:     !*noSync,
		})
		if err != nil {
			log.Fatalf("start Raft store: %v", err)
		}
		kvStore = rs
		closeStore = rs.Close
		log.Printf("mini-db Raft node %d started (peer=%s, data-dir=%q, sync=%v)", *nodeID, rs.PeerAddr(), *dataDir, !*noSync)
	} else {
		mvccStore, err := mvcc.NewStore(*dataDir, wal.Options{Sync: !*noSync})
		if err != nil {
			log.Fatalf("open MVCC store (data-dir=%q): %v", *dataDir, err)
		}
		kvStore = mvccStore
		closeStore = mvccStore.Close
		if *dataDir != "" {
			log.Printf("mini-db MVCC + WAL enabled at %s (sync=%v, rev=%d)", *dataDir, !*noSync, mvccStore.CurrentRev())
		} else {
			log.Printf("mini-db MVCC running in memory-only mode (WAL disabled, rev=%d)", mvccStore.CurrentRev())
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var httpServer *http.Server
	if *httpAddr != "" {
		srv := server.New(kvStore)
		httpServer = &http.Server{
			Addr:              *httpAddr,
			Handler:           srv.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
		}
		go func() {
			log.Printf("mini-db HTTP listening on %s", *httpAddr)
			if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatalf("HTTP server error: %v", err)
			}
		}()
	}

	var grpcServer *grpc.Server
	if *grpcAddr != "" {
		lis, err := net.Listen("tcp", *grpcAddr)
		if err != nil {
			log.Fatalf("gRPC listen error on %s: %v", *grpcAddr, err)
		}
		grpcServer = server.NewGRPCServer(kvStore)
		go func() {
			log.Printf("mini-db gRPC listening on %s", *grpcAddr)
			if err := grpcServer.Serve(lis); err != nil {
				log.Fatalf("gRPC server error: %v", err)
			}
		}()
	}

	<-ctx.Done()
	log.Println("shutting down mini-db...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	if httpServer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := httpServer.Shutdown(shutdownCtx); err != nil {
				log.Printf("HTTP graceful shutdown error: %v", err)
			}
		}()
	}
	if grpcServer != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			done := make(chan struct{})
			go func() {
				grpcServer.GracefulStop()
				close(done)
			}()
			select {
			case <-done:
			case <-shutdownCtx.Done():
				grpcServer.Stop()
			}
		}()
	}
	wg.Wait()

	if err := closeStore(); err != nil {
		log.Printf("close store error: %v", err)
	}
}
