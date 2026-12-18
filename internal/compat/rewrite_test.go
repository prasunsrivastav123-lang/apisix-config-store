package compat

import (
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

// atomicSetTxn is the request APISIX's core/etcd.lua atomic_set sends.
func atomicSetTxn(key string, rev int64) *etcdserverpb.TxnRequest {
	return &etcdserverpb.TxnRequest{
		Compare: []*etcdserverpb.Compare{{
			Key:         []byte(key),
			Target:      etcdserverpb.Compare_MOD,
			Result:      etcdserverpb.Compare_EQUAL,
			TargetUnion: &etcdserverpb.Compare_ModRevision{ModRevision: rev},
		}},
		Success: []*etcdserverpb.RequestOp{{
			Request: &etcdserverpb.RequestOp_RequestPut{
				RequestPut: &etcdserverpb.PutRequest{Key: []byte(key), Value: []byte("v")},
			},
		}},
	}
}

func TestRewriteTxnAddsFailureRange(t *testing.T) {
	in := atomicSetTxn("/apisix/routes/1", 42)
	out := RewriteTxn(in)

	if len(out.Failure) != 1 {
		t.Fatalf("want 1 failure op, got %d", len(out.Failure))
	}
	rng := out.Failure[0].GetRequestRange()
	if rng == nil || string(rng.Key) != "/apisix/routes/1" {
		t.Fatalf("failure op should be a Range on the same key, got %v", out.Failure[0])
	}
	if len(in.Failure) != 0 {
		t.Fatal("input request must not be modified")
	}
}

func TestRewriteTxnLeavesOtherShapesAlone(t *testing.T) {
	cases := map[string]*etcdserverpb.TxnRequest{
		"create (mod_revision 0)": atomicSetTxn("/k", 0),
		"already has failure": func() *etcdserverpb.TxnRequest {
			x := atomicSetTxn("/k", 5)
			x.Failure = []*etcdserverpb.RequestOp{{Request: &etcdserverpb.RequestOp_RequestRange{
				RequestRange: &etcdserverpb.RangeRequest{Key: []byte("/k")},
			}}}
			return x
		}(),
		"put on a different key": func() *etcdserverpb.TxnRequest {
			x := atomicSetTxn("/k", 5)
			x.Success[0].GetRequestPut().Key = []byte("/other")
			return x
		}(),
		"no compare":  {Success: atomicSetTxn("/k", 5).Success},
		"nil request": nil,
	}
	for name, in := range cases {
		t.Run(name, func(t *testing.T) {
			if got := RewriteTxn(in); got != in {
				t.Fatalf("request should be returned unchanged")
			}
		})
	}
}

func TestCompareDeleteTxnMatchesKineDeleteShape(t *testing.T) {
	txn := CompareDeleteTxn([]byte("/apisix/routes/1"), 42, true)
	if len(txn.Compare) != 1 || len(txn.Success) != 1 || len(txn.Failure) != 1 {
		t.Fatalf("unexpected shape: %v", txn)
	}
	cmp := txn.Compare[0]
	if cmp.Target != etcdserverpb.Compare_MOD || cmp.Result != etcdserverpb.Compare_EQUAL || cmp.GetModRevision() != 42 {
		t.Fatalf("compare must be mod_revision == 42, got %v", cmp)
	}
	del := txn.Success[0].GetRequestDeleteRange()
	if del == nil || string(del.Key) != "/apisix/routes/1" || !del.PrevKv || len(del.RangeEnd) != 0 {
		t.Fatalf("success op must be a single-key DeleteRange with prev_kv, got %v", txn.Success[0])
	}
	if rng := txn.Failure[0].GetRequestRange(); rng == nil || string(rng.Key) != "/apisix/routes/1" {
		t.Fatalf("failure op must be a Range on the same key, got %v", txn.Failure[0])
	}
}

func TestDeleteResponseFromTxn(t *testing.T) {
	t.Run("missing key is deleted=0, not an error", func(t *testing.T) {
		resp := DeleteResponseFromTxn(&etcdserverpb.TxnResponse{
			Header:    &etcdserverpb.ResponseHeader{Revision: 7},
			Succeeded: false,
		})
		if resp.Deleted != 0 || resp.Header.GetRevision() != 7 {
			t.Fatalf("got %v", resp)
		}
	})
	t.Run("sums deletes and prev kvs", func(t *testing.T) {
		resp := DeleteResponseFromTxn(&etcdserverpb.TxnResponse{
			Succeeded: true,
			Responses: []*etcdserverpb.ResponseOp{
				{Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: &etcdserverpb.DeleteRangeResponse{
					Deleted: 1, PrevKvs: []*mvccpb.KeyValue{{Key: []byte("/a")}},
				}}},
				{Response: &etcdserverpb.ResponseOp_ResponseDeleteRange{ResponseDeleteRange: &etcdserverpb.DeleteRangeResponse{
					Deleted: 1,
				}}},
			},
		})
		if resp.Deleted != 2 || len(resp.PrevKvs) != 1 {
			t.Fatalf("got %v", resp)
		}
	})
}

func TestRewriteRangeDropsSerializable(t *testing.T) {
	in := &etcdserverpb.RangeRequest{Key: []byte("/a"), Serializable: true}
	out := RewriteRange(in)
	if out.Serializable {
		t.Fatal("serializable should be cleared")
	}
	if !in.Serializable {
		t.Fatal("input must not be modified")
	}
	plain := &etcdserverpb.RangeRequest{Key: []byte("/a")}
	if RewriteRange(plain) != plain {
		t.Fatal("plain request should be returned unchanged")
	}
}
