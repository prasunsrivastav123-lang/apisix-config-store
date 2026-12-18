// Package compat adapts the etcd v3 requests that APISIX sends so that they
// can be served by Kine, and adapts Kine's responses back to what native etcd
// would return. Everything in this file is pure (no I/O) so it can be unit
// tested without a database.
package compat

import (
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// RewriteTxn adapts a Txn request to a shape Kine accepts.
//
// APISIX's atomic_set (used by Admin API PATCH) sends:
//
//	compare: [mod_revision(key) == rev]
//	success: [put(key)]
//	failure: []
//
// Kine only recognises the Kubernetes update shape, which also carries a
// failure Range on the same key. Adding that Range does not change the
// outcome of the transaction: on failure etcd would return no responses and
// APISIX only checks `succeeded`.
//
// Any other request is returned unchanged.
func RewriteTxn(txn *etcdserverpb.TxnRequest) *etcdserverpb.TxnRequest {
	if txn == nil {
		return txn
	}
	if len(txn.Compare) != 1 || len(txn.Success) != 1 || len(txn.Failure) != 0 {
		return txn
	}
	cmp := txn.Compare[0]
	if cmp.Target != etcdserverpb.Compare_MOD || cmp.Result != etcdserverpb.Compare_EQUAL {
		return txn
	}
	put := txn.Success[0].GetRequestPut()
	if put == nil || string(put.Key) != string(cmp.Key) {
		return txn
	}
	// mod_revision == 0 is Kine's "create" shape, which already works.
	if cmp.GetModRevision() == 0 {
		return txn
	}

	out := &etcdserverpb.TxnRequest{
		Compare: txn.Compare,
		Success: txn.Success,
		Failure: []*etcdserverpb.RequestOp{{
			Request: &etcdserverpb.RequestOp_RequestRange{
				RequestRange: &etcdserverpb.RangeRequest{Key: cmp.Key},
			},
		}},
	}
	return out
}

// CompareDeleteTxn builds the delete transaction Kine supports in every
// release: delete key only if its mod_revision is still rev, otherwise return
// its current value (failure Range).
//
// Kine v0.17.x's "bare delete" (no compare) tries to delete revision 0 and so
// never deletes anything, and it has no multi-key delete. Reading the
// revision first and using this shape works around both without patching Kine.
func CompareDeleteTxn(key []byte, rev int64, prevKV bool) *etcdserverpb.TxnRequest {
	return &etcdserverpb.TxnRequest{
		Compare: []*etcdserverpb.Compare{{
			Key:         key,
			Target:      etcdserverpb.Compare_MOD,
			Result:      etcdserverpb.Compare_EQUAL,
			TargetUnion: &etcdserverpb.Compare_ModRevision{ModRevision: rev},
		}},
		Success: []*etcdserverpb.RequestOp{{
			Request: &etcdserverpb.RequestOp_RequestDeleteRange{
				RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: key, PrevKv: prevKV},
			},
		}},
		Failure: []*etcdserverpb.RequestOp{{
			Request: &etcdserverpb.RequestOp_RequestRange{
				RequestRange: &etcdserverpb.RangeRequest{Key: key},
			},
		}},
	}
}

// DeleteResponseFromTxn converts the TxnResponse Kine returns for a delete
// into the DeleteRangeResponse native etcd returns. Deleting a key that does
// not exist is not an error in etcd: it succeeds with deleted == 0.
func DeleteResponseFromTxn(resp *etcdserverpb.TxnResponse) *etcdserverpb.DeleteRangeResponse {
	out := &etcdserverpb.DeleteRangeResponse{Header: resp.GetHeader()}
	for _, op := range resp.GetResponses() {
		if d := op.GetResponseDeleteRange(); d != nil {
			out.Deleted += d.Deleted
			out.PrevKvs = append(out.PrevKvs, d.PrevKvs...)
		}
	}
	return out
}

// RewriteRange clears options that do not change the result on a single
// source of truth but that Kine rejects. Serializable only allows a stale
// read from a follower in etcd; here every read hits the database.
func RewriteRange(r *etcdserverpb.RangeRequest) *etcdserverpb.RangeRequest {
	if r == nil || !r.Serializable {
		return r
	}
	cp := proto.Clone(r).(*etcdserverpb.RangeRequest)
	cp.Serializable = false
	return cp
}
