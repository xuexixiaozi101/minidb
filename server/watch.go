package server

import (
	"context"
	"errors"
	"io"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "mini-db/api/minidbpb"
	"mini-db/mvcc"
	"mini-db/store"
)

type watchGRPCServer struct {
	pb.UnimplementedWatchServer
	store     store.Store
	clusterID uint64
	memberID  uint64
}

// NewWatchGRPCServer creates a pb.WatchServer backed by s.
func NewWatchGRPCServer(s store.Store) pb.WatchServer {
	return &watchGRPCServer{
		store:     s,
		clusterID: defaultClusterID,
		memberID:  defaultMemberID,
	}
}

func (s *watchGRPCServer) Watch(stream pb.Watch_WatchServer) error {
	ms, ok := s.store.(mvccStore)
	if !ok {
		return status.Error(codes.Unimplemented, "watch requires MVCC store")
	}

	var (
		sendMu   sync.Mutex
		wmu      sync.Mutex
		watchers = make(map[int64]*mvcc.Watcher)
		wg       sync.WaitGroup
	)

	sendResp := func(resp *pb.WatchResponse) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		return stream.Send(resp)
	}

	defer func() {
		wmu.Lock()
		active := make([]*mvcc.Watcher, 0, len(watchers))
		for id, w := range watchers {
			active = append(active, w)
			delete(watchers, id)
		}
		wmu.Unlock()

		for _, w := range active {
			w.Cancel()
		}
		wg.Wait()
	}()

	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
			return nil
		}
		if err != nil {
			return err
		}

		switch u := req.RequestUnion.(type) {
		case *pb.WatchRequest_CreateRequest:
			creq := u.CreateRequest
			if creq == nil || len(creq.Key) == 0 {
				return status.Error(codes.InvalidArgument, "key is not provided")
			}

			w, curRev := ms.Watch(string(creq.Key), string(creq.RangeEnd), creq.StartRevision, creq.PrevKv)

			wmu.Lock()
			watchers[w.ID()] = w
			wmu.Unlock()

			if err := sendResp(&pb.WatchResponse{
				Header:  headerForStore(s.store, s.clusterID, s.memberID, curRev),
				WatchId: w.ID(),
				Created: true,
			}); err != nil {
				wmu.Lock()
				delete(watchers, w.ID())
				wmu.Unlock()
				w.Cancel()
				return err
			}

			wg.Add(1)
			go func(watcher *mvcc.Watcher) {
				defer wg.Done()
				for batch := range watcher.Chan() {
					if stream.Context().Err() != nil {
						return
					}
					resp := batchToProto(s.store, s.clusterID, s.memberID, batch)
					if err := sendResp(resp); err != nil {
						return
					}
					if batch.Canceled {
						wmu.Lock()
						delete(watchers, watcher.ID())
						wmu.Unlock()
						watcher.Cancel()
						return
					}
				}
			}(w)

		case *pb.WatchRequest_CancelRequest:
			creq := u.CancelRequest
			if creq == nil {
				continue
			}

			wmu.Lock()
			w := watchers[creq.WatchId]
			delete(watchers, creq.WatchId)
			wmu.Unlock()

			if w != nil {
				w.Cancel()
			}
			if err := sendResp(&pb.WatchResponse{
				Header:   headerForStore(s.store, s.clusterID, s.memberID, ms.CurrentRev()),
				WatchId:  creq.WatchId,
				Canceled: true,
			}); err != nil {
				return err
			}
		}
	}
}

func batchToProto(s store.Store, clusterID, memberID uint64, batch mvcc.WatchEventBatch) *pb.WatchResponse {
	events := make([]*pb.Event, 0, len(batch.Events))
	for _, ev := range batch.Events {
		evType := pb.Event_PUT
		if ev.Type == mvcc.EventDelete {
			evType = pb.Event_DELETE
		}
		pe := &pb.Event{
			Type: evType,
			Kv:   kvToProto(ev.KV, false),
		}
		if ev.PrevKV != nil {
			pe.PrevKv = kvToProto(*ev.PrevKV, false)
		}
		events = append(events, pe)
	}

	return &pb.WatchResponse{
		Header:          headerForStore(s, clusterID, memberID, batch.Revision),
		WatchId:         batch.WatchID,
		Canceled:        batch.Canceled,
		CompactRevision: batch.CompactRevision,
		CancelReason:    batch.CancelReason,
		Events:          events,
	}
}
