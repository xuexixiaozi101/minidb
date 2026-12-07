package server

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	pb "mini-db/api/minidbpb"
	"mini-db/lease"
	"mini-db/mvcc"
	"mini-db/raftnode"
	"mini-db/store"
)

const (
	defaultClusterID uint64 = 1
	defaultMemberID  uint64 = 1
)

type mvccStore interface {
	CurrentRev() int64
	RangeMVCC(key, rangeEnd string, rev int64) ([]mvcc.KeyValue, int64, error)
	PutMVCC(key, value string) (mvcc.KeyValue, *mvcc.KeyValue, error)
	DeleteRangeMVCC(key, rangeEnd string) ([]mvcc.KeyValue, int64, error)
	Compact(rev int64) (int64, error)
	Watch(key, rangeEnd string, startRev int64, prevKV bool) (*mvcc.Watcher, int64)
}

type clusterMeta interface {
	ClusterID() uint64
	MemberID() uint64
	RaftTerm() uint64
}

type contextMVCCReader interface {
	RangeMVCCContext(ctx context.Context, key, rangeEnd string, rev int64, serializable bool) ([]mvcc.KeyValue, int64, error)
}

type contextMVCCWriter interface {
	PutMVCCContext(ctx context.Context, key, value string) (mvcc.KeyValue, *mvcc.KeyValue, error)
	DeleteRangeMVCCContext(ctx context.Context, key, rangeEnd string) ([]mvcc.KeyValue, int64, error)
	CompactContext(ctx context.Context, rev int64) (int64, error)
}

type contextLeaseMVCCWriter interface {
	PutWithLeaseContext(ctx context.Context, key, value string, leaseID int64) (mvcc.KeyValue, *mvcc.KeyValue, error)
}

type directLeaseMVCCWriter interface {
	PutWithLease(key, value string, leaseID int64) (mvcc.KeyValue, *mvcc.KeyValue, error)
}

// kvGRPCServer implements minidbpb.KVServer, modeled after etcd's v3rpc.kvServer.
type kvGRPCServer struct {
	pb.UnimplementedKVServer
	store     store.Store
	clusterID uint64
	memberID  uint64
}

// NewKVGRPCServer creates a pb.KVServer backed by s.
func NewKVGRPCServer(s store.Store) pb.KVServer {
	return &kvGRPCServer{
		store:     s,
		clusterID: defaultClusterID,
		memberID:  defaultMemberID,
	}
}

// NewGRPCServer builds a *grpc.Server with the KV, Watch, Lease, and standard gRPC Health services registered,
// mirroring etcd/server/etcdserver/api/v3rpc.Server.
func NewGRPCServer(s store.Store, opts ...grpc.ServerOption) *grpc.Server {
	grpcServer := grpc.NewServer(opts...)
	pb.RegisterKVServer(grpcServer, NewKVGRPCServer(s))
	pb.RegisterWatchServer(grpcServer, NewWatchGRPCServer(s))
	pb.RegisterLeaseServer(grpcServer, NewLeaseGRPCServer(s))

	hsrv := health.NewServer()
	hsrv.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hsrv.SetServingStatus(pb.KV_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	hsrv.SetServingStatus(pb.Watch_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	hsrv.SetServingStatus(pb.Lease_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(grpcServer, hsrv)

	return grpcServer
}

func headerForStore(s store.Store, defaultCluster, defaultMember uint64, rev int64) *pb.ResponseHeader {
	if cm, ok := s.(clusterMeta); ok {
		return &pb.ResponseHeader{
			ClusterId: cm.ClusterID(),
			MemberId:  cm.MemberID(),
			Revision:  rev,
			RaftTerm:  cm.RaftTerm(),
		}
	}
	return &pb.ResponseHeader{
		ClusterId: defaultCluster,
		MemberId:  defaultMember,
		Revision:  rev,
	}
}

func kvToProto(kv mvcc.KeyValue, keysOnly bool) *pb.KeyValue {
	p := &pb.KeyValue{
		Key:            []byte(kv.Key),
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
		Version:        kv.Version,
		Lease:          kv.Lease,
	}
	if !keysOnly {
		p.Value = []byte(kv.Value)
	}
	return p
}

func mapMVCCError(err error) error {
	switch {
	case errors.Is(err, mvcc.ErrCompacted), errors.Is(err, mvcc.ErrFutureRev):
		return status.Error(codes.OutOfRange, err.Error())
	case errors.Is(err, lease.ErrLeaseNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, lease.ErrLeaseExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, lease.ErrInvalidTTL):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, raftnode.ErrNoLeader), errors.Is(err, raftnode.ErrStopped):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	default:
		return status.Errorf(codes.Internal, "store error: %v", err)
	}
}

func (s *kvGRPCServer) Range(ctx context.Context, r *pb.RangeRequest) (*pb.RangeResponse, error) {
	if len(r.Key) == 0 {
		return nil, status.Error(codes.InvalidArgument, "key is not provided")
	}

	var (
		entries []mvcc.KeyValue
		curRev  int64
		err     error
		isMVCC  bool
	)
	if cr, ok := s.store.(contextMVCCReader); ok {
		entries, curRev, err = cr.RangeMVCCContext(ctx, string(r.Key), string(r.RangeEnd), r.Revision, r.Serializable)
		isMVCC = true
	} else if ms, ok := s.store.(mvccStore); ok {
		entries, curRev, err = ms.RangeMVCC(string(r.Key), string(r.RangeEnd), r.Revision)
		isMVCC = true
	}

	if isMVCC {
		if err != nil {
			return nil, mapMVCCError(err)
		}

		totalCount := int64(len(entries))
		if r.CountOnly {
			return &pb.RangeResponse{
				Header: headerForStore(s.store, s.clusterID, s.memberID, curRev),
				Count:  totalCount,
			}, nil
		}

		more := false
		if r.Limit > 0 && int64(len(entries)) > r.Limit {
			entries = entries[:r.Limit]
			more = true
		}

		kvs := make([]*pb.KeyValue, 0, len(entries))
		for _, e := range entries {
			kvs = append(kvs, kvToProto(e, r.KeysOnly))
		}
		return &pb.RangeResponse{
			Header: headerForStore(s.store, s.clusterID, s.memberID, curRev),
			Kvs:    kvs,
			More:   more,
			Count:  totalCount,
		}, nil
	}

	if r.Revision > 0 {
		return nil, status.Error(codes.Unimplemented, "historical revision reads require MVCC store")
	}

	plainEntries := s.store.Range(string(r.Key), string(r.RangeEnd))
	totalCount := int64(len(plainEntries))

	if r.CountOnly {
		return &pb.RangeResponse{
			Header: headerForStore(s.store, s.clusterID, s.memberID, 0),
			Count:  totalCount,
		}, nil
	}

	more := false
	if r.Limit > 0 && int64(len(plainEntries)) > r.Limit {
		plainEntries = plainEntries[:r.Limit]
		more = true
	}

	kvs := make([]*pb.KeyValue, 0, len(plainEntries))
	for _, e := range plainEntries {
		kv := &pb.KeyValue{
			Key: []byte(e.Key),
		}
		if !r.KeysOnly {
			kv.Value = []byte(e.Value)
		}
		kvs = append(kvs, kv)
	}

	return &pb.RangeResponse{
		Header: headerForStore(s.store, s.clusterID, s.memberID, 0),
		Kvs:    kvs,
		More:   more,
		Count:  totalCount,
	}, nil
}

func (s *kvGRPCServer) Put(ctx context.Context, r *pb.PutRequest) (*pb.PutResponse, error) {
	if len(r.Key) == 0 {
		return nil, status.Error(codes.InvalidArgument, "key is not provided")
	}

	var (
		kv     mvcc.KeyValue
		prev   *mvcc.KeyValue
		err    error
		isMVCC bool
	)
	switch w := s.store.(type) {
	case contextLeaseMVCCWriter:
		kv, prev, err = w.PutWithLeaseContext(ctx, string(r.Key), string(r.Value), r.Lease)
		isMVCC = true
	case directLeaseMVCCWriter:
		kv, prev, err = w.PutWithLease(string(r.Key), string(r.Value), r.Lease)
		isMVCC = true
	case contextMVCCWriter:
		if r.Lease != 0 {
			return nil, status.Error(codes.Unimplemented, "lease requires lease-enabled store")
		}
		kv, prev, err = w.PutMVCCContext(ctx, string(r.Key), string(r.Value))
		isMVCC = true
	case mvccStore:
		if r.Lease != 0 {
			return nil, status.Error(codes.Unimplemented, "lease requires lease-enabled store")
		}
		kv, prev, err = w.PutMVCC(string(r.Key), string(r.Value))
		isMVCC = true
	}

	if isMVCC {
		if err != nil {
			return nil, mapMVCCError(err)
		}
		resp := &pb.PutResponse{
			Header: headerForStore(s.store, s.clusterID, s.memberID, kv.ModRevision),
		}
		if r.PrevKv && prev != nil {
			resp.PrevKv = kvToProto(*prev, false)
		}
		return resp, nil
	}

	if r.Lease != 0 {
		return nil, status.Error(codes.Unimplemented, "lease requires MVCC store")
	}

	resp := &pb.PutResponse{
		Header: headerForStore(s.store, s.clusterID, s.memberID, 0),
	}
	if r.PrevKv {
		prevVal, existed, err := s.store.PutWithPrev(string(r.Key), string(r.Value))
		if err != nil {
			return nil, status.Errorf(codes.Internal, "store error: %v", err)
		}
		if existed {
			resp.PrevKv = &pb.KeyValue{
				Key:   append([]byte(nil), r.Key...),
				Value: []byte(prevVal),
			}
		}
		return resp, nil
	}

	if err := s.store.Put(string(r.Key), string(r.Value)); err != nil {
		return nil, status.Errorf(codes.Internal, "store error: %v", err)
	}
	return resp, nil
}

func (s *kvGRPCServer) DeleteRange(ctx context.Context, r *pb.DeleteRangeRequest) (*pb.DeleteRangeResponse, error) {
	if len(r.Key) == 0 {
		return nil, status.Error(codes.InvalidArgument, "key is not provided")
	}

	if cw, ok := s.store.(contextMVCCWriter); ok {
		deleted, rev, err := cw.DeleteRangeMVCCContext(ctx, string(r.Key), string(r.RangeEnd))
		if err != nil {
			return nil, mapMVCCError(err)
		}
		resp := &pb.DeleteRangeResponse{
			Header:  headerForStore(s.store, s.clusterID, s.memberID, rev),
			Deleted: int64(len(deleted)),
		}
		if r.PrevKv && len(deleted) > 0 {
			resp.PrevKvs = make([]*pb.KeyValue, 0, len(deleted))
			for _, kv := range deleted {
				resp.PrevKvs = append(resp.PrevKvs, kvToProto(kv, false))
			}
		}
		return resp, nil
	}

	if ms, ok := s.store.(mvccStore); ok {
		deleted, rev, err := ms.DeleteRangeMVCC(string(r.Key), string(r.RangeEnd))
		if err != nil {
			return nil, mapMVCCError(err)
		}
		resp := &pb.DeleteRangeResponse{
			Header:  headerForStore(s.store, s.clusterID, s.memberID, rev),
			Deleted: int64(len(deleted)),
		}
		if r.PrevKv && len(deleted) > 0 {
			resp.PrevKvs = make([]*pb.KeyValue, 0, len(deleted))
			for _, kv := range deleted {
				resp.PrevKvs = append(resp.PrevKvs, kvToProto(kv, false))
			}
		}
		return resp, nil
	}

	deleted, err := s.store.DeleteRange(string(r.Key), string(r.RangeEnd))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "store error: %v", err)
	}
	resp := &pb.DeleteRangeResponse{
		Header:  headerForStore(s.store, s.clusterID, s.memberID, 0),
		Deleted: int64(len(deleted)),
	}
	if r.PrevKv && len(deleted) > 0 {
		resp.PrevKvs = make([]*pb.KeyValue, 0, len(deleted))
		for _, e := range deleted {
			resp.PrevKvs = append(resp.PrevKvs, &pb.KeyValue{
				Key:   []byte(e.Key),
				Value: []byte(e.Value),
			})
		}
	}
	return resp, nil
}

func (s *kvGRPCServer) Compact(ctx context.Context, r *pb.CompactionRequest) (*pb.CompactionResponse, error) {
	if cw, ok := s.store.(contextMVCCWriter); ok {
		rev, err := cw.CompactContext(ctx, r.Revision)
		if err != nil {
			return nil, mapMVCCError(err)
		}
		return &pb.CompactionResponse{
			Header: headerForStore(s.store, s.clusterID, s.memberID, rev),
		}, nil
	}

	ms, ok := s.store.(mvccStore)
	if !ok {
		return nil, status.Error(codes.Unimplemented, "compaction requires MVCC store")
	}
	rev, err := ms.Compact(r.Revision)
	if err != nil {
		return nil, mapMVCCError(err)
	}
	return &pb.CompactionResponse{
		Header: headerForStore(s.store, s.clusterID, s.memberID, rev),
	}, nil
}
