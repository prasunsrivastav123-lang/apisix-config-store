// Command apisix-config-store serves the subset of the etcd v3 HTTP/JSON API
// that Apache APISIX uses, backed by a relational database through Kine.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/k3s-io/kine/pkg/app"
	"github.com/k3s-io/kine/pkg/endpoint"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/prasunsrivastav123-lang/apisix-config-store/internal/compat"
	"github.com/prasunsrivastav123-lang/apisix-config-store/internal/gateway"
)

func main() {
	if err := run(); err != nil {
		slog.Error("apisix-config-store exited", "err", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		listenAddr      = flag.String("listen-address", "0.0.0.0:2379", "address for the etcd v3 HTTP/JSON API")
		dsn             = flag.String("endpoint", os.Getenv("APISIX_CONFIG_STORE_ENDPOINT"), "database DSN, e.g. postgres://user:pass@host:5432/db (env APISIX_CONFIG_STORE_ENDPOINT)")
		socketDir       = flag.String("socket-dir", os.TempDir(), "directory for internal unix sockets")
		compactInterval = flag.Duration("compact-interval", 5*time.Minute, "how often Kine compacts old revisions (0 disables)")
	)
	flag.Parse()

	if *dsn == "" {
		return errors.New("--endpoint is required")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Start Kine on an internal unix socket. app.Config gives us Kine's
	//    own defaults for everything we don't set.
	kineSock := filepath.Join(*socketDir, "apisix-config-store-kine.sock")
	kineCfg := app.Config([]string{
		"--endpoint", *dsn,
		"--listen-address", "unix://" + kineSock,
		"--compact-interval", compactInterval.String(),
	})
	etcdCfg, err := endpoint.Listen(ctx, kineCfg)
	if err != nil {
		return fmt.Errorf("start kine: %w", err)
	}
	if len(etcdCfg.Endpoints) == 0 {
		return errors.New("kine returned no endpoint")
	}

	kineConn, err := grpc.NewClient(etcdCfg.Endpoints[0], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial kine: %w", err)
	}
	defer kineConn.Close()

	// 2. Our compatibility layer, as a gRPC server on a second internal socket.
	compatSock := filepath.Join(*socketDir, "apisix-config-store.sock")
	_ = os.Remove(compatSock)
	compatLis, err := net.Listen("unix", compatSock)
	if err != nil {
		return fmt.Errorf("listen %s: %w", compatSock, err)
	}
	grpcSrv := grpc.NewServer()
	compat.NewServer(kineConn).Register(grpcSrv)
	go func() {
		if err := grpcSrv.Serve(compatLis); err != nil {
			slog.Error("compat gRPC server stopped", "err", err)
		}
	}()
	defer grpcSrv.GracefulStop()

	compatConn, err := grpc.NewClient("unix://"+compatSock, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dial compat server: %w", err)
	}
	defer compatConn.Close()

	// 3. The HTTP/JSON gateway APISIX talks to.
	handler, err := gateway.NewHandler(ctx, compatConn)
	if err != nil {
		return err
	}
	httpSrv := &http.Server{
		Addr:              *listenAddr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
	}

	errc := make(chan error, 1)
	go func() {
		slog.Info("serving etcd v3 HTTP/JSON API", "addr", *listenAddr)
		errc <- httpSrv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return httpSrv.Shutdown(shutdownCtx)
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
