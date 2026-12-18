package gateway

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"time"

	"farexec/internal/rpc"
	"farexec/internal/transport"
)

const shutdownGrace = 500 * time.Millisecond

type connections struct {
	mu      sync.Mutex
	clients map[string]*rpc.Client
	stop    chan struct{}
	wg      sync.WaitGroup
}

func (c *connections) get(ctx context.Context, alias string, remote remoteConfig) (*rpc.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.stop:
		return nil, errors.New("gateway is shutting down")
	default:
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if client := c.clients[alias]; client != nil {
		select {
		case <-client.Done():
		default:
			return client, nil
		}
	}

	cmd, err := transport.Command(remote.Command, remote.Escape, "rpc")
	if err != nil {
		return nil, err
	}
	// Own stdout separately so Wait can reap the child while RPC reads its final response.
	stdout, childOut, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer childOut.Close()
	cmd.Stdout = childOut
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		stdout.Close()
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		stdin.Close()
		stdout.Close()
		return nil, err
	}
	client := rpc.NewClient(stdout, stdin)
	c.clients[alias] = client
	c.wg.Go(func() { reap(cmd, stdin, stdout, client, c.stop, alias) })
	return client, nil
}

func (c *connections) close() {
	c.mu.Lock()
	close(c.stop)
	c.mu.Unlock()
	c.wg.Wait()
}

func reap(cmd *exec.Cmd, stdin, stdout io.Closer, client *rpc.Client, stop <-chan struct{}, alias string) {
	clientDone := client.Done()
	exited := make(chan struct{})
	var waitErr error
	go func() {
		waitErr = cmd.Wait()
		close(exited)
	}()
	select {
	case <-clientDone:
	case <-stop:
	case <-exited:
		// A descendant may keep stdout open after the executor exits.
		select {
		case <-clientDone:
		case <-stop:
		case <-time.After(shutdownGrace):
		}
	}
	_ = stdin.Close()
	select {
	case <-exited:
	case <-time.After(shutdownGrace):
		_ = cmd.Process.Kill()
		<-exited
	}
	_ = stdout.Close()
	<-clientDone
	stopping := false
	select {
	case <-stop:
		stopping = true
	default:
	}
	if waitErr != nil && !stopping {
		slog.Warn("remote RPC process ended", "component", "gateway", "remote", alias, "error", waitErr)
	}
}

func logRemoteRPCError(alias, method string, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	slog.Warn("remote RPC failed", "component", "gateway", "remote", alias, "method", method, "error", err)
}
