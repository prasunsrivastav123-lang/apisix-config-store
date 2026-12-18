// Package gateway serves the etcd v3 HTTP/JSON API (the grpc-gateway that
// native etcd exposes on its client port), which is what APISIX's
// lua-resty-etcd client talks to.
package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	etcdgw "go.etcd.io/etcd/api/v3/etcdserverpb/gw"
	"go.etcd.io/etcd/api/v3/version"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"
)

// EmulatedVersion is reported on /version. lua-resty-etcd uses the cluster
// version to pick the /v3 API prefix.
const EmulatedVersion = "3.5.0"

// NewHandler returns an http.Handler serving /v3/* (proxied to the gRPC
// server behind conn) and /version.
//
// The JSON marshaler options match the ones native etcd uses in
// server/embed/serve.go, so responses have the same field names.
func NewHandler(ctx context.Context, conn *grpc.ClientConn) (http.Handler, error) {
	gwmux := runtime.NewServeMux(
		runtime.WithMarshalerOption(runtime.MIMEWildcard,
			&runtime.HTTPBodyMarshaler{
				Marshaler: &runtime.JSONPb{
					MarshalOptions: protojson.MarshalOptions{
						UseProtoNames:   true,
						EmitUnpopulated: false,
					},
					UnmarshalOptions: protojson.UnmarshalOptions{
						DiscardUnknown: true,
					},
				},
			},
		),
	)

	for _, register := range []func(context.Context, *runtime.ServeMux, *grpc.ClientConn) error{
		etcdgw.RegisterKVHandler,
		etcdgw.RegisterWatchHandler,
		etcdgw.RegisterLeaseHandler,
	} {
		if err := register(ctx, gwmux, conn); err != nil {
			return nil, fmt.Errorf("register gateway handler: %w", err)
		}
	}

	mux := http.NewServeMux()
	mux.Handle("/v3/", gwmux)
	mux.HandleFunc("/version", serveVersion)
	return mux, nil
}

func serveVersion(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(version.Versions{
		Server:  EmulatedVersion,
		Cluster: EmulatedVersion,
	})
}
