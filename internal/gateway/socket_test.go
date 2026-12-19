package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"farexec/internal/rpc"
	"farexec/internal/transfer"
	"farexec/internal/transport"
)

func TestSocketAuthenticationAndRPC(t *testing.T) {
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) {
			address := transport.Address{Network: network}
			if network == "tcp" {
				address.Value = "127.0.0.1:0"
			} else {
				dir, err := os.MkdirTemp("", "fx")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.RemoveAll(dir) })
				address.Value = filepath.Join(dir, "server")
				address.Origin = "http://farexec"
			}
			l, cleanup, err := listenSocket(address)
			if err != nil {
				t.Fatal(err)
			}
			defer cleanup()
			if network == "tcp" {
				address.Origin = "http://" + l.Addr().String()
			}
			if network == "unix" {
				if _, cleanup, err := listenSocket(address); err == nil {
					cleanup()
					t.Fatal("replaced an existing socket")
				}
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			var calls atomic.Int32
			e := &executor{handle: func(_ context.Context, _ string, _ json.RawMessage) (any, error) { return calls.Add(1), nil }}
			done := make(chan error, 1)
			go func() { done <- serveSocket(ctx, l, e, "secret") }()
			for _, token := range []string{"", "invalid", "secret"} {
				socket := transport.NewSocket(address, token)
				defer socket.Close()
				for _, endpoint := range []struct{ method, path string }{{"POST", "/rpc"}, {"POST", "/pull"}, {"PUT", "/push"}} {
					req, err := http.NewRequestWithContext(t.Context(), endpoint.method, address.Origin+endpoint.path, strings.NewReader(`{"jsonrpc":"2.0","method":"probe","id":7}`))
					if err != nil {
						t.Fatal(err)
					}
					res, err := socket.Do(req)
					if err != nil {
						t.Fatal(err)
					}
					_, _ = io.Copy(io.Discard, res.Body)
					res.Body.Close()
					want := http.StatusUnauthorized
					if token == "secret" {
						want = http.StatusNotFound
						if endpoint.path == "/rpc" {
							want = http.StatusOK
						}
					}
					if res.StatusCode != want {
						t.Fatalf("%s %s: got %d, want %d", network, endpoint.path, res.StatusCode, want)
					}
				}
			}
			if calls.Load() != 1 {
				t.Fatal("unauthorized RPC executed")
			}
			stop()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSocketRPCRequestLimitAndNoReplay(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	}))
	defer server.Close()
	address, err := transport.ParseAddress(server.URL, false)
	if err != nil {
		t.Fatal(err)
	}
	socket := transport.NewSocket(address, "secret")
	defer socket.Close()
	d := discovery{remotes: map[string]remoteConfig{"fixture": {socket: socket}}}
	if err := d.call(t.Context(), "fixture", "exec.start", struct{}{}, nil); err == nil || !strings.Contains(err.Error(), unknownOutcome) {
		t.Fatalf("submitted RPC: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("submission repeated %d times", calls.Load())
	}
	oversized := map[string]string{"text": strings.Repeat("x", rpc.MaxMessageSize)}
	if err := d.call(t.Context(), "fixture", "exec.start", oversized, nil); err == nil || !strings.Contains(err.Error(), "4 MiB") {
		t.Fatalf("oversized RPC: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatal("oversized request was sent")
	}
}

func TestSocketTransferTerminalStatus(t *testing.T) {
	for _, test := range []struct {
		trailer    string
		pushStatus int
		want       string
	}{
		{"succeeded", 204, "succeeded"},
		{"failed", 204, "failed"},
		{"", 204, "failed"},
		{"succeeded", 500, "failed"},
	} {
		t.Run(test.trailer+"-"+strconv.Itoa(test.pushStatus), func(t *testing.T) {
			payload := bytes.Repeat([]byte{0, 1, 255}, 8192)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/pull":
					w.Header().Set("Trailer", transport.TransferStatus)
					_, _ = w.Write(payload)
					if test.trailer != "" {
						w.Header().Set(transport.TransferStatus, test.trailer)
					}
				case "/push":
					body, err := io.ReadAll(r.Body)
					if test.trailer == "succeeded" && (err != nil || !bytes.Equal(body, payload)) {
						t.Errorf("push: bytes=%d, %v", len(body), err)
					}
					w.WriteHeader(test.pushStatus)
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			address, err := transport.ParseAddress(srv.URL, false)
			if err != nil {
				t.Fatal(err)
			}
			socket := transport.NewSocket(address, "")
			defer socket.Close()
			source, err := socketPull(socket, pullRequest{Instance: "run", Base: "/workspace", Files: []string{"."}})
			if err != nil {
				t.Fatal(err)
			}
			manager := transfer.New()
			defer manager.Close()
			got, err := manager.StartStreams(t.Context(), source, socketPush(socket, "run", "/workspace", false), func() {}, 3*time.Second)
			if err != nil || got.Status != test.want || got.Partial != (test.want == "failed") {
				t.Fatalf("transfer: %+v, %v", got, err)
			}
		})
	}
}

func TestSocketTransferCancellation(t *testing.T) {
	pullStarted := make(chan struct{})
	pullStopped := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pull":
			w.Header().Set("Trailer", transport.TransferStatus)
			_, _ = fmt.Fprint(w, "partial")
			_ = http.NewResponseController(w).Flush()
			close(pullStarted)
			<-r.Context().Done()
			close(pullStopped)
		case "/push":
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()
	address, err := transport.ParseAddress(server.URL, false)
	if err != nil {
		t.Fatal(err)
	}
	socket := transport.NewSocket(address, "")
	defer socket.Close()
	pull, err := socketPull(socket, pullRequest{Instance: "run", Base: "/workspace", Files: []string{"."}})
	if err != nil {
		t.Fatal(err)
	}
	m := transfer.New()
	defer m.Close()
	job, err := m.StartStreams(t.Context(), pull, socketPush(socket, "run", "/workspace", false), func() {}, 0)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-pullStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("pull did not start")
	}
	if _, err := m.Cancel(job.Job); err != nil {
		t.Fatal(err)
	}
	got, err := m.Poll(t.Context(), job.Job, 3*time.Second, "completion")
	if err != nil || got.Status != "cancelled" || !got.Partial {
		t.Fatalf("cancel: %+v, %v", got, err)
	}
	select {
	case <-pullStopped:
	case <-time.After(3 * time.Second):
		t.Fatal("pull request did not stop")
	}
}

func TestSocketTransportBlocksRedirect(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("redirect received a request")
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	address, err := transport.ParseAddress(redirect.URL, false)
	if err != nil {
		t.Fatal(err)
	}
	socket := transport.NewSocket(address, "secret")
	defer socket.Close()
	client := rpc.HTTPClient{URL: address.Origin + "/rpc", Do: socket.Do}
	if err := client.Call(t.Context(), "describe", nil, nil); err == nil {
		t.Fatal("accepted redirect")
	}
}

func TestServerShutdownCancelsRPC(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	started := make(chan struct{})
	e := &executor{handle: func(ctx context.Context, _ string, _ json.RawMessage) (any, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- serveSocket(ctx, listener, e, "") }()
	address, err := transport.ParseAddress("http://"+listener.Addr().String(), false)
	if err != nil {
		t.Fatal(err)
	}
	socket := transport.NewSocket(address, "")
	defer socket.Close()
	client := rpc.HTTPClient{URL: address.Origin + "/rpc", Do: socket.Do}
	call := make(chan error, 1)
	go func() { call <- client.Call(t.Context(), "wait", nil, nil) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("request did not start")
	}
	stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("server did not stop")
	}
	if err := <-call; err == nil {
		t.Fatal("in-flight RPC did not fail")
	}
}
