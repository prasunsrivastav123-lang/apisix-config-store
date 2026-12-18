package compat

import (
	"context"
	"errors"
	"io"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrKeepAliveUnsupported is returned for lease keepalive. Lease renewal is
// out of scope for the first version: we report it explicitly instead of
// pretending the lease was renewed.
var ErrKeepAliveUnsupported = status.Error(codes.Unimplemented,
	"lease keepalive is not supported by apisix-config-store")

// Server implements the subset of the etcd v3 gRPC API that APISIX uses and
// forwards it to a Kine backend, rewriting requests where Kine's behaviour
// differs from native etcd.
type Server struct {
	etcdserverpb.UnimplementedKVServer
	etcdserverpb.UnimplementedWatchServer
	etcdserverpb.UnimplementedLeaseServer

	kv    etcdserverpb.KVClient
	watch etcdserverpb.WatchClient
	lease etcdserverpb.LeaseClient
}

// NewServer returns a Server that forwards to the Kine gRPC endpoint behind conn.
func NewServer(conn grpc.ClientConnInterface) *Server {
	return &Server{
		kv:    etcdserverpb.NewKVClient(conn),
		watch: etcdserverpb.NewWatchClient(conn),
		lease: etcdserverpb.NewLeaseClient(conn),
	}
}

// Register registers the KV, Watch and Lease services on s.
func (s *Server) Register(gs grpc.ServiceRegistrar) {
	etcdserverpb.RegisterKVServer(gs, s)
	etcdserverpb.RegisterWatchServer(gs, s)
	etcdserverpb.RegisterLeaseServer(gs, s)
}

// ---- KV ----

func (s *Server) Range(ctx context.Context, r *etcdserverpb.RangeRequest) (*etcdserverpb.RangeResponse, error) {
	// Errors are returned as errors, never as an empty result.
	return s.kv.Range(ctx, RewriteRange(r))
}

func (s *Server) Put(ctx context.Context, r *etcdserverpb.PutRequest) (*etcdserverpb.PutResponse, error) {
	return s.kv.Put(ctx, r)
}

func (s *Server) Txn(ctx context.Context, r *etcdserverpb.TxnRequest) (*etcdserverpb.TxnResponse, error) {
	return s.kv.Txn(ctx, RewriteTxn(r))
}

func (s *Server) Compact(ctx context.Context, r *etcdserverpb.CompactionRequest) (*etcdserverpb.CompactionResponse, error) {
	return s.kv.Compact(ctx, r)
}

// maxDeleteRetries bounds how often a single-key delete is retried when the
// key changes between reading its revision and deleting it.
const maxDeleteRetries = 5

// DeleteRange is not implemented by Kine, but Kine's compare-and-delete
// transaction is. Like etcd, deleting a missing key succeeds with deleted=0.
func (s *Server) DeleteRange(ctx context.Context, r *etcdserverpb.DeleteRangeRequest) (*etcdserverpb.DeleteRangeResponse, error) {
	if len(r.RangeEnd) == 0 {
		return s.deleteKey(ctx, r.Key, r.PrevKv)
	}

	// Prefix delete (APISIX rmdir): list the keys, then delete them one by
	// one. Not atomic; tracked as an open question in docs/compatibility.md.
	list, err := s.kv.Range(ctx, &etcdserverpb.RangeRequest{
		Key: r.Key, RangeEnd: r.RangeEnd, KeysOnly: true,
	})
	if err != nil {
		return nil, err
	}
	out := &etcdserverpb.DeleteRangeResponse{Header: list.Header}
	for _, kv := range list.Kvs {
		resp, err := s.deleteKey(ctx, kv.Key, r.PrevKv)
		if err != nil {
			return nil, err
		}
		out.Header = resp.Header
		out.Deleted += resp.Deleted
		out.PrevKvs = append(out.PrevKvs, resp.PrevKvs...)
	}
	return out, nil
}

// deleteKey deletes one key: read its current mod_revision, then delete it
// only if it has not changed in between, retrying if it has.
func (s *Server) deleteKey(ctx context.Context, key []byte, prevKV bool) (*etcdserverpb.DeleteRangeResponse, error) {
	for attempt := 0; attempt < maxDeleteRetries; attempt++ {
		cur, err := s.kv.Range(ctx, &etcdserverpb.RangeRequest{Key: key})
		if err != nil {
			return nil, err
		}
		if len(cur.Kvs) == 0 {
			return &etcdserverpb.DeleteRangeResponse{Header: cur.Header}, nil
		}
		resp, err := s.kv.Txn(ctx, CompareDeleteTxn(key, cur.Kvs[0].ModRevision, prevKV))
		if err != nil {
			return nil, err
		}
		if resp.Succeeded {
			return DeleteResponseFromTxn(resp), nil
		}
	}
	return nil, status.Errorf(codes.Aborted, "delete %q: key kept changing, gave up after %d attempts", key, maxDeleteRetries)
}

// ---- Lease ----

func (s *Server) LeaseGrant(ctx context.Context, r *etcdserverpb.LeaseGrantRequest) (*etcdserverpb.LeaseGrantResponse, error) {
	return s.lease.LeaseGrant(ctx, r)
}

func (s *Server) LeaseRevoke(ctx context.Context, r *etcdserverpb.LeaseRevokeRequest) (*etcdserverpb.LeaseRevokeResponse, error) {
	return s.lease.LeaseRevoke(ctx, r)
}

func (s *Server) LeaseKeepAlive(etcdserverpb.Lease_LeaseKeepAliveServer) error {
	return ErrKeepAliveUnsupported
}

// ---- Watch ----

// Watch proxies the bidirectional watch stream to Kine.
//
// When the client half-closes its side (the HTTP gateway does this after it
// has forwarded the request body), native etcd keeps sending events. Kine
// instead ends the whole stream when it sees EOF, so we keep the upstream
// send side open until the client goes away.
func (s *Server) Watch(stream etcdserverpb.Watch_WatchServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	up, err := s.watch.Watch(ctx)
	if err != nil {
		return err
	}

	errc := make(chan error, 2)

	go func() {
		for {
			req, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return // keep upstream open; wait for ctx or downstream error
			}
			if err != nil {
				errc <- err
				return
			}
			if err := up.Send(req); err != nil {
				errc <- err
				return
			}
		}
	}()

	go func() {
		for {
			resp, err := up.Recv()
			if err != nil {
				errc <- err
				return
			}
			if err := stream.Send(resp); err != nil {
				errc <- err
				return
			}
		}
	}()

	select {
	case <-ctx.Done():
		return nil
	case err := <-errc:
		if errors.Is(err, io.EOF) || errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
}
