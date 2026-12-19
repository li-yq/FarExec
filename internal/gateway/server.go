package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"farexec/internal/rpc"
	"farexec/internal/transport"
)

func ServeSocket(ctx context.Context, config, listen string, token, tokenFile *string) error {
	address, err := transport.ParseAddress(listen, true)
	if err != nil {
		return err
	}
	secret, err := transport.ReadToken(token, tokenFile)
	if err != nil {
		return err
	}
	e, err := newExecutor(config, true)
	if err != nil {
		return err
	}
	defer e.close()
	listener, cleanup, err := listenSocket(address)
	if err != nil {
		return err
	}
	defer cleanup()
	actual := address.Value
	if address.Network == "tcp" {
		actual = listener.Addr().String()
	}
	slog.Info("executor listening", "address", actual, "network", address.Network)
	if secret == "" {
		slog.Warn("executor socket authentication disabled")
	}
	return serveSocket(ctx, listener, e, secret)
}

func listenSocket(address transport.Address) (net.Listener, func(), error) {
	if address.Network == "tcp" {
		l, err := net.Listen("tcp", address.Value)
		if err != nil {
			return nil, nil, err
		}
		return l, func() { _ = l.Close() }, nil
	}
	// Publish an already-private socket atomically. Link refuses an existing
	// destination and the listener still owns the staging path.
	dir, err := os.MkdirTemp(filepath.Dir(address.Value), ".fx")
	if err != nil {
		return nil, nil, err
	}
	stage := filepath.Join(dir, "s")
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: stage, Net: "unix"})
	if err != nil {
		_ = os.Remove(dir)
		return nil, nil, err
	}
	defer func() { _ = os.Remove(stage); _ = os.Remove(dir) }()
	if err := os.Chmod(stage, 0600); err != nil {
		_ = l.Close()
		return nil, nil, err
	}
	info, err := os.Lstat(stage)
	if err == nil {
		err = os.Link(stage, address.Value)
	}
	if err != nil {
		_ = l.Close()
		return nil, nil, err
	}
	l.SetUnlinkOnClose(false)
	return l, func() {
		_ = l.Close()
		if current, err := os.Lstat(address.Value); err == nil && os.SameFile(info, current) {
			_ = os.Remove(address.Value)
		}
	}, nil
}

func serveSocket(ctx context.Context, listener net.Listener, e *executor, token string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	mux.Handle("/rpc", rpc.HTTPHandler(e.handle))
	mux.HandleFunc("/pull", e.pull)
	mux.HandleFunc("/push", e.push)
	var active sync.WaitGroup
	var mu sync.Mutex
	stopping := false
	server := &http.Server{
		BaseContext:       func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       90 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			if stopping {
				mu.Unlock()
				http.Error(w, "executor is stopping", http.StatusServiceUnavailable)
				return
			}
			active.Add(1)
			mu.Unlock()
			defer active.Done()
			if token != "" && !authorized(r, token) {
				w.Header().Set("WWW-Authenticate", "Bearer")
				w.Header().Set("Connection", "close")
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			mux.ServeHTTP(w, r)
		}),
	}
	serveDone := make(chan struct{})
	shutdown := context.AfterFunc(ctx, func() {
		defer close(serveDone)
		mu.Lock()
		stopping = true
		mu.Unlock()
		_ = server.Close()
	})
	err := server.Serve(listener)
	cancel()
	if !shutdown() {
		<-serveDone
	} else {
		mu.Lock()
		stopping = true
		mu.Unlock()
		_ = server.Close()
	}
	active.Wait()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func authorized(r *http.Request, token string) bool {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return false
	}
	scheme, value, ok := strings.Cut(values[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	got, want := sha256.Sum256([]byte(value)), sha256.Sum256([]byte(token))
	return subtle.ConstantTimeCompare(got[:], want[:]) == 1
}
