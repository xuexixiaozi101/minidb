package raftnode

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"mini-db/raft"
)

const (
	peerSendBufferSize = 128
	maxRaftMessageSize = 16 << 20 // 16 MiB
)

// peerTransport exchanges serialized raft.Message frames over HTTP between cluster peers.
type peerTransport struct {
	selfID uint64
	peers  map[uint64]string
	stepFn func(ctx context.Context, msg raft.Message) error

	sendCh     map[uint64]chan raft.Message
	httpClient *http.Client
	httpServer *http.Server
	listener   net.Listener

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func newPeerTransport(
	selfID uint64,
	peers map[uint64]string,
	stepFn func(ctx context.Context, msg raft.Message) error,
) *peerTransport {
	sendCh := make(map[uint64]chan raft.Message, len(peers))
	for id := range peers {
		if id == selfID {
			continue
		}
		sendCh[id] = make(chan raft.Message, peerSendBufferSize)
	}
	return &peerTransport{
		selfID: selfID,
		peers:  peers,
		stepFn: stepFn,
		sendCh: sendCh,
		httpClient: &http.Client{
			Timeout: 1 * time.Second,
		},
		stopCh: make(chan struct{}),
	}
}

func (t *peerTransport) Start(lis net.Listener, listenAddr string) error {
	if lis == nil {
		var err error
		lis, err = net.Listen("tcp", listenAddr)
		if err != nil {
			return fmt.Errorf("raftnode: listen peer %s: %w", listenAddr, err)
		}
	}
	t.listener = lis

	mux := http.NewServeMux()
	mux.HandleFunc("/raft", t.handleRaft)

	t.httpServer = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 2 * time.Second,
	}

	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		if err := t.httpServer.Serve(lis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			// Listener closed during shutdown is expected.
		}
	}()

	for id, addr := range t.peers {
		if id == t.selfID {
			continue
		}
		ch := t.sendCh[id]
		t.wg.Add(1)
		go t.runPeerSender(addr, ch)
	}

	return nil
}

func (t *peerTransport) Addr() string {
	if t.listener != nil {
		return t.listener.Addr().String()
	}
	return ""
}

func (t *peerTransport) Send(msgs []raft.Message) {
	for _, msg := range msgs {
		if msg.To == 0 || msg.To == t.selfID {
			continue
		}
		ch, ok := t.sendCh[msg.To]
		if !ok {
			continue
		}
		// Never block the Raft Ready loop; Raft will retransmit dropped messages if needed.
		select {
		case ch <- msg:
		default:
		}
	}
}

func (t *peerTransport) Stop() {
	t.stopOnce.Do(func() {
		close(t.stopCh)
		if t.httpServer != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = t.httpServer.Shutdown(ctx)
			cancel()
		}
		if t.listener != nil {
			_ = t.listener.Close()
		}
		t.wg.Wait()
	})
}

func (t *peerTransport) handleRaft(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRaftMessageSize))
	if err != nil {
		http.Error(w, "read body failed", http.StatusBadRequest)
		return
	}

	var msg raft.Message
	if err := json.Unmarshal(body, &msg); err != nil {
		http.Error(w, "invalid raft.Message", http.StatusBadRequest)
		return
	}

	if err := t.stepFn(r.Context(), msg); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (t *peerTransport) runPeerSender(addr string, ch <-chan raft.Message) {
	defer t.wg.Done()
	url := "http://" + addr + "/raft"

	for {
		select {
		case <-t.stopCh:
			return
		case msg := <-ch:
			_ = t.sendOne(url, msg)
		}
	}
}

func (t *peerTransport) sendOne(url string, msg raft.Message) error {
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := t.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode >= 300 {
		return fmt.Errorf("peer returned HTTP %d", resp.StatusCode)
	}
	return nil
}
