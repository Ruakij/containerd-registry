// Command containerd-registry serves the OCI distribution API from the
// containerd of its node.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path"
	"syscall"
	"time"

	"github.com/Ruakij/containerd-registry/internal/config"
	"github.com/Ruakij/containerd-registry/internal/route"
	"github.com/Ruakij/containerd-registry/internal/server"
	"github.com/Ruakij/containerd-registry/internal/store"
)

var (
	// Set by the build process
	version = "dev"
)

func main() {
	configPath := flag.String("config", "/etc/containerd-registry/config.yml", "path to the config file")
	showVersion := flag.Bool("version", false, "show version")
	flag.Parse()

	if *showVersion {
		fmt.Println(path.Base(os.Args[0]), version)
		return
	}
	if err := run(*configPath); err != nil {
		slog.Error("exiting", "error", err)
		os.Exit(1)
	}
}

func run(configPath string) error {
	cfg, err := config.Load(configPath)
	if err != nil {
		return err
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.Log.Level)); err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	routes := route.New(cfg.Proxy)
	st, err := store.New(ctx, cfg.Storage.Containerd.Address, routes.Allows, time.Duration(cfg.Proxy.FailureTTL), time.Duration(cfg.Proxy.TagTTL))
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	srv := newServer(net.JoinHostPort(cfg.HTTP.Address, cfg.HTTP.Port), server.New(st, router{routes}, logger, server.Errors{
		NotFound:        store.ErrNotFound,
		UnknownUpstream: route.ErrUnknownUpstream,
		InvalidName:     route.ErrInvalidName,
	}))
	tcp, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return err
	}
	connections := newListener(tcp.(*net.TCPListener), cfg.HTTP.MaxConnections)
	errc := make(chan error, 1)
	go func() {
		logger.Info("serving", "address", srv.Addr, "version", version)
		if cfg.HTTP.TLS != nil {
			errc <- srv.ServeTLS(connections, cfg.HTTP.TLS.Cert, cfg.HTTP.TLS.Key)
		} else {
			errc <- srv.Serve(connections)
		}
	}()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	return shutdown(srv, shutdownTimeout)
}

// shutdownTimeout leaves room within the 30s grace period of a pod.
const shutdownTimeout = 25 * time.Second

// shutdown lets running requests finish within timeout and cuts the others,
// which clients retry like any broken download.
func shutdown(srv *http.Server, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := srv.Shutdown(ctx)
	if errors.Is(err, context.DeadlineExceeded) {
		slog.Warn("cutting the requests still running at shutdown")
		return srv.Close()
	}
	return err
}

// sendBuffer caps the kernel send buffer of a connection. It counts against the
// memory limit of the pod and grows to MiBs per slow client otherwise.
const sendBuffer = 256 << 10

func newServer(addr string, handler http.Handler) *http.Server {
	// HTTP/2 would hold the memory of many requests for each connection.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	return &http.Server{
		Protocols:         protocols,
		ErrorLog:          log.New(serverLog{}, "", 0),
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		// Ends a request whose announced body never comes. It does not limit
		// the response.
		ReadTimeout: 10 * time.Second,
		// containerd leaves the connections of a pull idle, each of which
		// counts against the connection limit.
		IdleTimeout: time.Second,
		// The default of 1 MiB would let the connections hold more than the
		// memory limit of the chart in request headers.
		MaxHeaderBytes: 32 << 10,
	}
}

// router adapts route.Router to the fully qualified name the server works with.
type router struct{ *route.Router }

func (r router) Resolve(name, ns string) (string, error) {
	repo, err := r.Router.Resolve(name, ns)
	return repo.String(), err
}
