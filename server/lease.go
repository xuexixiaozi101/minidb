package server

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "mini-db/api/minidbpb"
	"mini-db/lease"
	"mini-db/store"
)

type directLeaseStore interface {
	GrantLease(id, ttl int64) (lease.LeaseInfo, int64, error)
	RevokeLease(id int64) (int64, error)
	RenewLease(id int64) (int64, int64, error)
	LeaseTimeToLive(id int64, includeKeys bool) (lease.LeaseInfo, int64, error)
}

type contextLeaseStore interface {
	GrantLeaseContext(ctx context.Context, id, ttl int64) (lease.LeaseInfo, int64, error)
	RevokeLeaseContext(ctx context.Context, id int64) (int64, error)
	RenewLeaseContext(ctx context.Context, id int64) (int64, int64, error)
	LeaseTimeToLiveContext(ctx context.Context, id int64, includeKeys bool) (lease.LeaseInfo, int64, error)
}

type leaseGRPCServer struct {
	pb.UnimplementedLeaseServer
	store     store.Store
	clusterID uint64
	memberID  uint64
}

// NewLeaseGRPCServer creates a pb.LeaseServer backed by s.
func NewLeaseGRPCServer(s store.Store) pb.LeaseServer {
	return &leaseGRPCServer{
		store:     s,
		clusterID: defaultClusterID,
		memberID:  defaultMemberID,
	}
}

func (ls *leaseGRPCServer) LeaseGrant(ctx context.Context, r *pb.LeaseGrantRequest) (*pb.LeaseGrantResponse, error) {
	var (
		info lease.LeaseInfo
		rev  int64
		err  error
	)
	switch s := ls.store.(type) {
	case contextLeaseStore:
		info, rev, err = s.GrantLeaseContext(ctx, r.ID, r.TTL)
	case directLeaseStore:
		info, rev, err = s.GrantLease(r.ID, r.TTL)
	default:
		return nil, status.Error(codes.Unimplemented, "lease requires MVCC store")
	}
	if err != nil {
		return nil, mapMVCCError(err)
	}
	return &pb.LeaseGrantResponse{
		Header: headerForStore(ls.store, ls.clusterID, ls.memberID, rev),
		ID:     info.ID,
		TTL:    info.TTL,
	}, nil
}

func (ls *leaseGRPCServer) LeaseRevoke(ctx context.Context, r *pb.LeaseRevokeRequest) (*pb.LeaseRevokeResponse, error) {
	var (
		rev int64
		err error
	)
	switch s := ls.store.(type) {
	case contextLeaseStore:
		rev, err = s.RevokeLeaseContext(ctx, r.ID)
	case directLeaseStore:
		rev, err = s.RevokeLease(r.ID)
	default:
		return nil, status.Error(codes.Unimplemented, "lease requires MVCC store")
	}
	if err != nil {
		return nil, mapMVCCError(err)
	}
	return &pb.LeaseRevokeResponse{
		Header: headerForStore(ls.store, ls.clusterID, ls.memberID, rev),
	}, nil
}

func (ls *leaseGRPCServer) LeaseTimeToLive(ctx context.Context, r *pb.LeaseTimeToLiveRequest) (*pb.LeaseTimeToLiveResponse, error) {
	var (
		info lease.LeaseInfo
		rev  int64
		err  error
	)
	switch s := ls.store.(type) {
	case contextLeaseStore:
		info, rev, err = s.LeaseTimeToLiveContext(ctx, r.ID, r.Keys)
	case directLeaseStore:
		info, rev, err = s.LeaseTimeToLive(r.ID, r.Keys)
	default:
		return nil, status.Error(codes.Unimplemented, "lease requires MVCC store")
	}
	if errors.Is(err, lease.ErrLeaseNotFound) {
		return &pb.LeaseTimeToLiveResponse{
			Header: headerForStore(ls.store, ls.clusterID, ls.memberID, currentRevForStore(ls.store)),
			ID:     r.ID,
			TTL:    -1,
		}, nil
	}
	if err != nil {
		return nil, mapMVCCError(err)
	}

	keys := make([][]byte, 0, len(info.Keys))
	for _, k := range info.Keys {
		keys = append(keys, []byte(k))
	}
	return &pb.LeaseTimeToLiveResponse{
		Header:     headerForStore(ls.store, ls.clusterID, ls.memberID, rev),
		ID:         info.ID,
		TTL:        info.TTL,
		GrantedTTL: info.GrantedTTL,
		Keys:       keys,
	}, nil
}

func (ls *leaseGRPCServer) LeaseKeepAlive(stream pb.Lease_LeaseKeepAliveServer) error {
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) || status.Code(err) == codes.Canceled {
			return nil
		}
		if err != nil {
			return err
		}

		var (
			ttl int64
			rev int64
		)
		switch s := ls.store.(type) {
		case contextLeaseStore:
			ttl, rev, err = s.RenewLeaseContext(stream.Context(), req.ID)
		case directLeaseStore:
			ttl, rev, err = s.RenewLease(req.ID)
		default:
			return status.Error(codes.Unimplemented, "lease requires MVCC store")
		}

		if errors.Is(err, lease.ErrLeaseNotFound) {
			ttl = 0
			rev = currentRevForStore(ls.store)
		} else if err != nil {
			return mapMVCCError(err)
		}

		if err := stream.Send(&pb.LeaseKeepAliveResponse{
			Header: headerForStore(ls.store, ls.clusterID, ls.memberID, rev),
			ID:     req.ID,
			TTL:    ttl,
		}); err != nil {
			return err
		}
	}
}

func currentRevForStore(s store.Store) int64 {
	if ms, ok := s.(mvccStore); ok {
		return ms.CurrentRev()
	}
	return 0
}
