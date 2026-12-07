package client

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	pb "mini-db/api/minidbpb"
	"mini-db/store"
)

// Client is a gRPC client for mini-db, modeled after etcd/client/v3.Client.
type Client struct {
	conn   *grpc.ClientConn
	kv     pb.KVClient
	watch  pb.WatchClient
	lease  pb.LeaseClient
	health healthpb.HealthClient
}

// New connects to a mini-db gRPC endpoint (for example, "127.0.0.1:2379").
func New(target string, opts ...grpc.DialOption) (*Client, error) {
	if len(opts) == 0 {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", target, err)
	}
	return &Client{
		conn:   conn,
		kv:     pb.NewKVClient(conn),
		watch:  pb.NewWatchClient(conn),
		lease:  pb.NewLeaseClient(conn),
		health: healthpb.NewHealthClient(conn),
	}, nil
}

// Close closes the underlying gRPC connection.
func (c *Client) Close() error {
	return c.conn.Close()
}

// Health checks the serving status of the mini-db KV service.
func (c *Client) Health(ctx context.Context) (healthpb.HealthCheckResponse_ServingStatus, error) {
	resp, err := c.health.Check(ctx, &healthpb.HealthCheckRequest{
		Service: pb.KV_ServiceDesc.ServiceName,
	})
	if err != nil {
		return healthpb.HealthCheckResponse_UNKNOWN, err
	}
	return resp.Status, nil
}

type opConfig struct {
	rangeEnd      string
	isPrefix      bool
	isFromKey     bool
	limit         int64
	rev           int64
	leaseID       int64
	serializable  bool
	prevKV        bool
	keysOnly      bool
	countOnly     bool
	createdNotify bool
}

// OpOption configures Get, Put, Delete, or Watch operations, mirroring etcd clientv3.OpOption.
type OpOption func(*opConfig)

// WithPrefix queries, deletes, or watches all keys with the given key as prefix.
func WithPrefix() OpOption {
	return func(o *opConfig) {
		o.isPrefix = true
	}
}

// WithRange sets the exclusive upper bound [key, rangeEnd) for Get, Delete, or Watch.
func WithRange(rangeEnd string) OpOption {
	return func(o *opConfig) {
		o.rangeEnd = rangeEnd
	}
}

// WithFromKey queries, deletes, or watches all keys >= key.
func WithFromKey() OpOption {
	return func(o *opConfig) {
		o.isFromKey = true
	}
}

// WithLimit limits the number of keys returned by Get.
func WithLimit(n int64) OpOption {
	return func(o *opConfig) {
		o.limit = n
	}
}

// WithRev sets the point-in-time revision for Get, or the inclusive start revision for Watch.
func WithRev(rev int64) OpOption {
	return func(o *opConfig) {
		o.rev = rev
	}
}

// WithLease attaches a lease ID to a Put operation.
func WithLease(id int64) OpOption {
	return func(o *opConfig) {
		o.leaseID = id
	}
}

// WithSerializable makes Get serve locally without a Raft ReadIndex quorum check.
func WithSerializable() OpOption {
	return func(o *opConfig) {
		o.serializable = true
	}
}

// WithPrevKV asks the server to return the previous key-value pair(s) on Put, Delete, or Watch.
func WithPrevKV() OpOption {
	return func(o *opConfig) {
		o.prevKV = true
	}
}

// WithKeysOnly omits values from Get responses.
func WithKeysOnly() OpOption {
	return func(o *opConfig) {
		o.keysOnly = true
	}
}

// WithCountOnly returns only the count of matching keys in Get responses.
func WithCountOnly() OpOption {
	return func(o *opConfig) {
		o.countOnly = true
	}
}

// WithCreatedNotify emits the initial Created WatchResponse on the Watch channel.
func WithCreatedNotify() OpOption {
	return func(o *opConfig) {
		o.createdNotify = true
	}
}

func resolveKeyRange(key string, cfg *opConfig) ([]byte, []byte) {
	if cfg.isPrefix {
		if key == "" {
			return []byte{0}, []byte{0}
		}
		return []byte(key), []byte(store.PrefixRangeEnd(key))
	}
	if cfg.isFromKey {
		if key == "" {
			return []byte{0}, []byte{0}
		}
		return []byte(key), []byte{0}
	}
	return []byte(key), []byte(cfg.rangeEnd)
}

func applyOpts(opts []OpOption) opConfig {
	var cfg opConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// Put stores a key-value pair via gRPC.
func (c *Client) Put(ctx context.Context, key, value string, opts ...OpOption) (*pb.PutResponse, error) {
	cfg := applyOpts(opts)
	return c.kv.Put(ctx, &pb.PutRequest{
		Key:    []byte(key),
		Value:  []byte(value),
		PrevKv: cfg.prevKV,
		Lease:  cfg.leaseID,
	})
}

// Get retrieves key-value pairs via gRPC Range.
func (c *Client) Get(ctx context.Context, key string, opts ...OpOption) (*pb.RangeResponse, error) {
	cfg := applyOpts(opts)
	k, end := resolveKeyRange(key, &cfg)
	return c.kv.Range(ctx, &pb.RangeRequest{
		Key:          k,
		RangeEnd:     end,
		Limit:        cfg.limit,
		KeysOnly:     cfg.keysOnly,
		CountOnly:    cfg.countOnly,
		Revision:     cfg.rev,
		Serializable: cfg.serializable,
	})
}

// Delete removes keys via gRPC DeleteRange.
func (c *Client) Delete(ctx context.Context, key string, opts ...OpOption) (*pb.DeleteRangeResponse, error) {
	cfg := applyOpts(opts)
	k, end := resolveKeyRange(key, &cfg)
	return c.kv.DeleteRange(ctx, &pb.DeleteRangeRequest{
		Key:      k,
		RangeEnd: end,
		PrevKv:   cfg.prevKV,
	})
}

// Compact compacts the MVCC event history up to rev.
func (c *Client) Compact(ctx context.Context, rev int64) (*pb.CompactionResponse, error) {
	return c.kv.Compact(ctx, &pb.CompactionRequest{Revision: rev})
}

// Grant allocates a new lease with ttl seconds.
func (c *Client) Grant(ctx context.Context, ttl int64) (*pb.LeaseGrantResponse, error) {
	return c.lease.LeaseGrant(ctx, &pb.LeaseGrantRequest{TTL: ttl})
}

// Revoke revokes a lease and deletes all attached keys.
func (c *Client) Revoke(ctx context.Context, id int64) (*pb.LeaseRevokeResponse, error) {
	return c.lease.LeaseRevoke(ctx, &pb.LeaseRevokeRequest{ID: id})
}

// TimeToLive queries a lease's remaining TTL and optionally its attached keys.
func (c *Client) TimeToLive(ctx context.Context, id int64, withKeys bool) (*pb.LeaseTimeToLiveResponse, error) {
	return c.lease.LeaseTimeToLive(ctx, &pb.LeaseTimeToLiveRequest{ID: id, Keys: withKeys})
}

// KeepAliveOnce renews a lease once via a LeaseKeepAlive stream.
func (c *Client) KeepAliveOnce(ctx context.Context, id int64) (*pb.LeaseKeepAliveResponse, error) {
	stream, err := c.lease.LeaseKeepAlive(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stream.CloseSend() }()

	if err := stream.Send(&pb.LeaseKeepAliveRequest{ID: id}); err != nil {
		return nil, err
	}
	return stream.Recv()
}

// KeepAlive continuously renews lease id until ctx is canceled or the lease expires/is revoked.
func (c *Client) KeepAlive(ctx context.Context, id int64) (<-chan *pb.LeaseKeepAliveResponse, error) {
	stream, err := c.lease.LeaseKeepAlive(ctx)
	if err != nil {
		return nil, err
	}
	if err := stream.Send(&pb.LeaseKeepAliveRequest{ID: id}); err != nil {
		_ = stream.CloseSend()
		return nil, err
	}
	first, err := stream.Recv()
	if err != nil {
		_ = stream.CloseSend()
		return nil, err
	}

	ch := make(chan *pb.LeaseKeepAliveResponse, 16)
	ch <- first
	if first.TTL <= 0 {
		_ = stream.CloseSend()
		close(ch)
		return ch, nil
	}

	interval := max(time.Duration(first.TTL)*time.Second/3, 300*time.Millisecond)

	go func() {
		defer close(ch)
		defer func() { _ = stream.CloseSend() }()

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := stream.Send(&pb.LeaseKeepAliveRequest{ID: id}); err != nil {
					return
				}
				resp, err := stream.Recv()
				if err != nil {
					return
				}
				select {
				case ch <- resp:
				case <-ctx.Done():
					return
				}
				if resp.TTL <= 0 {
					return
				}
			}
		}
	}()

	return ch, nil
}

// Watch subscribes to MVCC events matching key (and range options) via gRPC bidirectional streaming.
// It waits for the server's creation acknowledgment before returning so immediate subsequent writes are never missed.
func (c *Client) Watch(ctx context.Context, key string, opts ...OpOption) <-chan *pb.WatchResponse {
	ch := make(chan *pb.WatchResponse, 16)
	cfg := applyOpts(opts)
	k, end := resolveKeyRange(key, &cfg)

	stream, err := c.watch.Watch(ctx)
	if err != nil {
		close(ch)
		return ch
	}

	err = stream.Send(&pb.WatchRequest{
		RequestUnion: &pb.WatchRequest_CreateRequest{
			CreateRequest: &pb.WatchCreateRequest{
				Key:           k,
				RangeEnd:      end,
				StartRevision: cfg.rev,
				PrevKv:        cfg.prevKV,
			},
		},
	})
	if err != nil {
		_ = stream.CloseSend()
		close(ch)
		return ch
	}

	ack, err := stream.Recv()
	if err != nil {
		_ = stream.CloseSend()
		close(ch)
		return ch
	}
	if cfg.createdNotify || ack.Canceled {
		ch <- ack
	}
	if ack.Canceled {
		_ = stream.CloseSend()
		close(ch)
		return ch
	}

	go func() {
		defer close(ch)
		defer func() { _ = stream.CloseSend() }()
		for {
			resp, err := stream.Recv()
			if err != nil {
				return
			}
			select {
			case ch <- resp:
			case <-ctx.Done():
				return
			}
			if resp.Canceled {
				return
			}
		}
	}()

	return ch
}
