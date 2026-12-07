package raft

import (
	"context"
	"slices"
	"sync"
)

type stepReq struct {
	msg  Message
	resp chan error
}

// Node is a concurrency-safe event-loop wrapper around the deterministic Raft state machine,
// following etcd/raft.Node's Tick/Step/Propose/ReadIndex/Ready/Advance protocol.
type Node struct {
	r        *Raft
	tickc    chan struct{}
	propc    chan stepReq
	recvc    chan Message
	readyc   chan Ready
	advancec chan struct{}
	stopc    chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// StartNode creates a Raft state machine from cfg and launches its event loop goroutine.
func StartNode(cfg Config) (*Node, error) {
	r, err := NewRaft(cfg)
	if err != nil {
		return nil, err
	}
	n := &Node{
		r:        r,
		tickc:    make(chan struct{}, 128),
		propc:    make(chan stepReq),
		recvc:    make(chan Message, 256),
		readyc:   make(chan Ready),
		advancec: make(chan struct{}),
		stopc:    make(chan struct{}),
		done:     make(chan struct{}),
	}
	go n.run()
	return n, nil
}

func (n *Node) run() {
	defer close(n.done)

	var (
		readyc   chan Ready
		advancec chan struct{}
		rd       Ready
		waitAdv  bool
	)

	for {
		if !waitAdv && n.r.HasReady() {
			rd = n.r.Ready()
			readyc = n.readyc
		} else {
			readyc = nil
		}

		if waitAdv {
			advancec = n.advancec
		} else {
			advancec = nil
		}

		select {
		case <-n.tickc:
			n.r.Tick()
		case req := <-n.propc:
			err := n.r.Step(req.msg)
			req.resp <- err
		case msg := <-n.recvc:
			_ = n.r.Step(msg)
		case readyc <- rd:
			waitAdv = true
		case <-advancec:
			n.r.Advance(rd)
			rd = Ready{}
			waitAdv = false
		case <-n.stopc:
			return
		}
	}
}

// Tick increments the internal logical clock by one tick. Non-blocking if the tick buffer is full.
func (n *Node) Tick() {
	select {
	case n.tickc <- struct{}{}:
	case <-n.done:
	default:
	}
}

// Propose submits data to be replicated through Raft.
func (n *Node) Propose(ctx context.Context, data []byte) error {
	return n.stepWithResp(ctx, Message{
		Type:    MsgProp,
		Entries: []Entry{{Data: slices.Clone(data)}},
	})
}

// ReadIndex requests a quorum-confirmed linearizable read index associated with rctx.
func (n *Node) ReadIndex(ctx context.Context, rctx []byte) error {
	return n.stepWithResp(ctx, Message{
		Type:    MsgReadIndex,
		Context: slices.Clone(rctx),
	})
}

// Step feeds an inbound peer Message into the Raft state machine.
func (n *Node) Step(ctx context.Context, msg Message) error {
	select {
	case n.recvc <- msg:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return ErrStopped
	}
}

func (n *Node) stepWithResp(ctx context.Context, msg Message) error {
	resp := make(chan error, 1)
	select {
	case n.propc <- stepReq{msg: msg, resp: resp}:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return ErrStopped
	}

	select {
	case err := <-resp:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return ErrStopped
	}
}

// Ready returns the channel delivering pending Raft Ready structs.
func (n *Node) Ready() <-chan Ready {
	return n.readyc
}

// Advance notifies the Node that the application has finished processing the last Ready.
func (n *Node) Advance() {
	select {
	case n.advancec <- struct{}{}:
	case <-n.done:
	}
}

// Stop terminates the Node's event loop and waits for it to exit.
func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		close(n.stopc)
		<-n.done
	})
}
