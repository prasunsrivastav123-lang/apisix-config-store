package compat

import (
	"context"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"google.golang.org/grpc"
)

// fakeKV is a tiny stand-in for Kine's KV service. It only understands the
// requests deleteKey sends: single-key Range and compare-mod-revision delete.
type fakeKV struct {
	etcdserverpb.KVClient // nil; calling anything not overridden panics

	rev  int64
	keys map[string]int64 // key -> mod_revision

	// bumpOnTxn simulates another writer changing the key this many times
	// right before our delete transaction runs.
	bumpOnTxn int
	txns      int
}

func newFakeKV(keys ...string) *fakeKV {
	f := &fakeKV{keys: map[string]int64{}}
	for _, k := range keys {
		f.rev++
		f.keys[k] = f.rev
	}
	return f
}

func (f *fakeKV) header() *etcdserverpb.ResponseHeader {
	return &etcdserverpb.ResponseHeader{Revision: f.rev}
}

func (f *fakeKV) Range(_ context.Context, r *etcdserverpb.RangeRequest, _ ...grpc.CallOption) (*etcdserverpb.RangeResponse, error) {
	resp := &etcdserverpb.RangeResponse{Header: f.header()}
	if len(r.RangeEnd) == 0 {
		if mod, ok := f.keys[string(r.Key)]; ok {
			resp.Kvs = []*mvccpb.KeyValue{{Key: r.Key, ModRevision: mod}}
		}
		return resp, nil
	}
	for k, mod := range f.keys {
		if k >= string(r.Key) && k < string(r.RangeEnd) {
			resp.Kvs = append(resp.Kvs, &mvccpb.KeyValue{Key: []byte(k), ModRevision: mod})
		}
	}
	return resp, nil
}

func (f *fakeKV) Txn(_ context.Context, r *etcdserverpb.TxnRequest, _ ...grpc.CallOption) (*etcdserverpb.TxnResponse, error) {
	f.txns++
	key := string(r.Compare[0].Key)
	if f.bumpOnTxn > 0 {
		f.bumpOnTxn--
		f.rev++
		f.keys[key] = f.rev
	}
	if mod, ok := f.keys[key]; !ok || mod != r.Compare[0].GetModRevision() {
		return &etcdserverpb.TxnResponse{Header: f.header(), Succeeded: false}, nil
	}
	delete(f.keys, key)
	f.rev++
	return &etcdserverpb.TxnResponse{
		Header:    f.header(),
		Succeeded: true,
		Responses: []*etcdserverpb.ResponseOp{{Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{
			ResponseDeleteRange: &etcdserverpb.DeleteRangeResponse{Header: f.header(), Deleted: 1},
		}}},
	}, nil
}

func TestDeleteRangeExistingKey(t *testing.T) {
	kv := newFakeKV("/apisix/routes/1")
	s := &Server{kv: kv}

	resp, err := s.DeleteRange(context.Background(), &etcdserverpb.DeleteRangeRequest{Key: []byte("/apisix/routes/1")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Deleted != 1 {
		t.Fatalf("deleted = %d, want 1", resp.Deleted)
	}
	if _, still := kv.keys["/apisix/routes/1"]; still {
		t.Fatal("key was not deleted")
	}
}

func TestDeleteRangeMissingKeyIsNotAnError(t *testing.T) {
	s := &Server{kv: newFakeKV()}
	resp, err := s.DeleteRange(context.Background(), &etcdserverpb.DeleteRangeRequest{Key: []byte("/nope")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Deleted != 0 {
		t.Fatalf("deleted = %d, want 0", resp.Deleted)
	}
}

func TestDeleteRangeRetriesWhenKeyChanges(t *testing.T) {
	kv := newFakeKV("/k")
	kv.bumpOnTxn = 2 // someone updates the key twice under us
	s := &Server{kv: kv}

	resp, err := s.DeleteRange(context.Background(), &etcdserverpb.DeleteRangeRequest{Key: []byte("/k")})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Deleted != 1 || kv.txns != 3 {
		t.Fatalf("deleted = %d after %d txns, want 1 after 3", resp.Deleted, kv.txns)
	}
}

func TestDeleteRangeGivesUpEventually(t *testing.T) {
	kv := newFakeKV("/k")
	kv.bumpOnTxn = maxDeleteRetries
	s := &Server{kv: kv}

	if _, err := s.DeleteRange(context.Background(), &etcdserverpb.DeleteRangeRequest{Key: []byte("/k")}); err == nil {
		t.Fatal("expected an error, not a silent success")
	}
}

func TestDeleteRangePrefix(t *testing.T) {
	kv := newFakeKV("/c/1/credentials/a", "/c/1/credentials/b", "/c/2/credentials/x")
	s := &Server{kv: kv}

	resp, err := s.DeleteRange(context.Background(), &etcdserverpb.DeleteRangeRequest{
		Key: []byte("/c/1/credentials/"), RangeEnd: []byte("/c/1/credentials0"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.Deleted != 2 {
		t.Fatalf("deleted = %d, want 2", resp.Deleted)
	}
	if _, ok := kv.keys["/c/2/credentials/x"]; !ok {
		t.Fatal("key outside the prefix was deleted")
	}
}
