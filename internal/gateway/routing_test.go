package gateway

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"farexec/internal/rpc"
)

func TestRPCReconnectRetryBoundary(t *testing.T) {
	const endpoint = `
read -r request || exit 1
if [ ! -e "$1" ]; then
    : > "$1"
    exit 0
fi
: > "$1.retried"
printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{"instructions":"second connection"}}'
`
	for _, method := range []string{"describe", "exec.start"} {
		t.Run(method, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "seen")
			d := discovery{
				timeout: time.Second,
				conns:   connections{stop: make(chan struct{}), clients: make(map[string]*rpc.Client)},
				remotes: map[string]remoteConfig{
					"alpha": {Command: []string{"/bin/sh", "-c", endpoint, "endpoint", marker}, Escape: "none"},
				},
			}
			t.Cleanup(d.conns.close)
			var out describeResult
			err := d.call(t.Context(), "alpha", method, struct{}{}, &out)
			_, retryErr := os.Stat(marker + ".retried")
			if method == "describe" {
				if err != nil || out.Instructions == nil || *out.Instructions != "second connection" || retryErr != nil {
					t.Fatalf("read did not retry: %+v, %v, %v", out, err, retryErr)
				}
			} else if err == nil || !strings.Contains(err.Error(), unknownOutcome) || !os.IsNotExist(retryErr) {
				t.Fatalf("submission failure = %v, retry marker = %v", err, retryErr)
			}
		})
	}
}

func TestSubmissionHasSeparateRPCDeadline(t *testing.T) {
	const endpoint = `
read -r request || exit 1
sleep 0.2
printf '%s\n' '{"jsonrpc":"2.0","id":1,"result":{}}'
`
	d := discovery{
		timeout: 50 * time.Millisecond, submitTimeout: 2 * time.Second,
		conns: connections{stop: make(chan struct{}), clients: make(map[string]*rpc.Client)},
		remotes: map[string]remoteConfig{
			"alpha": {Command: []string{"/bin/sh", "-c", endpoint}, Escape: "none"},
		},
	}
	t.Cleanup(d.conns.close)
	if err := d.call(t.Context(), "alpha", "exec.start", struct{}{}, nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := d.call(ctx, "alpha", "exec.start", struct{}{}, nil); err == nil ||
		!strings.Contains(err.Error(), "not sent") || strings.Contains(err.Error(), unknownOutcome) {
		t.Fatalf("already canceled submission = %v", err)
	}
}
