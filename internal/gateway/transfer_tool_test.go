package gateway

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"farexec/internal/resource"
	"farexec/internal/transfer"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func assertToolError(t *testing.T, session *mcp.ClientSession, name string, args any, want string) {
	t.Helper()
	result := callTool(t, session, name, args)
	if !result.IsError || len(result.Content) != 1 {
		t.Fatalf("%s expected a tool error, got %+v", name, result)
	}
	if text, ok := result.Content[0].(*mcp.TextContent); !ok || !strings.Contains(text.Text, want) {
		t.Fatalf("%s error does not contain %q: %+v", name, want, result.Content)
	}
}

func TestTransferTools(t *testing.T) {
	output := filepath.Join(t.TempDir(), "received")
	const command = `
dst=$1
shift
case "$1" in
pull)
	[ "$#" = 8 ] && [ "$2" = --instance ] && [ "$3" = prep ] &&
		[ "$4" = --base ] && [ "$6" = -- ] && [ "$7" = "*.csv" ] &&
		[ "$8" = "-name" ] || exit 12
	case "$5" in
	"/source's files") printf 'stream' ;;
	/hold) printf 'partial'; exec sleep 60 ;;
	*) exit 13 ;;
	esac
	;;
push)
	[ "$#" = 6 ] && [ "$2" = --instance ] && [ "$3" = run ] &&
		[ "$4" = --base ] && [ "$5" = "/target dir" ] &&
		[ "$6" = --overwrite ] || exit 14
	exec cat > "$dst"
	;;
*) exit 15 ;;
esac
`
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{
			"alpha": {Command: []string{"/bin/sh", "-c", command, "test-endpoint", output}, Escape: "none"},
		},
		timeout: time.Second, maxYield: 2 * time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, _ json.RawMessage) (any, error) {
			t.Errorf("transfer invoked RPC %q", method)
			return nil, nil
		},
	})
	start := func(base string) transfer.Snapshot {
		t.Helper()
		return toolResult[transfer.Snapshot](t, session, "remote_transfer", map[string]any{
			"source_base": base, "target_base": "remote://run@alpha/target%20dir",
			"files": []string{"*.csv", "-name"}, "overwrite": true, "yield_time_ms": 0,
		})
	}
	poll := func(job, waitFor string, yield int) transfer.Snapshot {
		t.Helper()
		return toolResult[transfer.Snapshot](t, session, "remote_poll", map[string]any{
			"job": job, "wait_for": waitFor, "yield_time_ms": yield,
		})
	}
	completed := start("remote://prep@alpha/source%27s%20files")
	if !strings.HasPrefix(completed.Job, "transfer://") {
		t.Fatalf("invalid transfer receipt: %+v", completed)
	}
	completed = poll(completed.Job, "completion", 2000)
	if completed.Status != "succeeded" || completed.BytesTransferred != int64(len("stream")) {
		t.Fatalf("unexpected completed transfer: %+v", completed)
	}
	if got, err := os.ReadFile(output); err != nil || string(got) != "stream" {
		t.Fatalf("received %q, err=%v", got, err)
	}

	running := start("remote://prep@alpha/hold")
	progress := toolResult[map[string]json.RawMessage](t, session, "remote_poll", map[string]any{
		"job": running.Job, "yield_time_ms": 500,
	})
	if string(progress["status"]) != `"running"` || string(progress["bytes_transferred"]) != "7" {
		t.Fatalf("unexpected transfer progress: %s, %s", progress["status"], progress["bytes_transferred"])
	}
	for _, field := range []string{"exit_code", "output", "next_cursor", "output_eof", "job_id", "instance"} {
		if _, ok := progress[field]; ok {
			t.Errorf("transfer returned executor job field %q", field)
		}
	}
	if waited := poll(running.Job, "completion", 25); waited.Status != "running" || waited.BytesTransferred != 7 {
		t.Fatalf("unexpected completion wait snapshot: %+v", waited)
	}

	first := toolResult[transferJobsResult](t, session, "remote_jobs", map[string]any{"limit": 1})
	if first.Scope != "gateway_transfers" || len(first.Jobs) != 1 || first.NextCursor == "" {
		t.Fatalf("unexpected first transfer page: %+v", first)
	}
	last := toolResult[transferJobsResult](t, session, "remote_jobs", map[string]any{"limit": 1, "cursor": first.NextCursor})
	if last.Scope != "gateway_transfers" || len(last.Jobs) != 1 || last.NextCursor != "" || last.Jobs[0].Job == first.Jobs[0].Job {
		t.Fatalf("unexpected last transfer page: %+v", last)
	}
	filtered := toolResult[transferJobsResult](t, session, "remote_jobs", map[string]any{"status": "succeeded", "limit": 0})
	if len(filtered.Jobs) != 1 || filtered.Jobs[0].Job != completed.Job || filtered.NextCursor != "" {
		t.Fatalf("unexpected filtered transfer page: %+v", filtered)
	}
	assertToolError(t, session, "remote_jobs", map[string]any{"status": "exited"}, "")
	assertToolError(t, session, "remote_jobs", map[string]any{"limit": -1}, "")
	assertToolError(t, session, "remote_jobs", map[string]any{"cursor": first.NextCursor, "status": "succeeded"}, "")
	assertToolError(t, session, "remote_poll", map[string]any{"job": running.Job, "cursor": "1"}, "cursor")
	assertToolError(t, session, "remote_poll", map[string]any{"job": running.Job, "wait_for": "anything"}, "wait_for")
	assertToolError(t, session, "remote_cancel", map[string]any{"job": "transfer://other-gateway/unknown"}, "")

	cancelled := toolResult[transfer.Snapshot](t, session, "remote_cancel", map[string]any{"job": running.Job})
	if cancelled.Job != running.Job || !cancelled.CancelRequested || cancelled.Status != "running" && cancelled.Status != "cancelled" {
		t.Fatalf("unexpected cancellation receipt: %+v", cancelled)
	}
	cancelled = poll(running.Job, "completion", 2000)
	if cancelled.Status != "cancelled" || !cancelled.Partial || !cancelled.CancelRequested {
		t.Fatalf("unexpected cancelled transfer: %+v", cancelled)
	}
}

func TestTransferRejectsInvalidInputs(t *testing.T) {
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {Command: []string{"/unused"}, Escape: "none"}},
	}, nil)
	for _, test := range []struct {
		source, target string
		files          []string
		want           string
	}{
		{"remote://alpha", "remote://run@alpha/target", []string{"x"}, "source_base"},
		{"remote://prep@alpha", "remote://run@alpha/target", []string{"x"}, "source_base"},
		{"remote://prep@unknown/source", "remote://run@alpha/target", []string{"x"}, "remote is not configured"},
		{"remote://prep@alpha/source", "remote://run@unknown/target", []string{"x"}, "invalid target_base"},
		{"remote://prep@alpha/source", "remote://run@alpha/%2E%2E", []string{"x"}, "invalid target_base"},
		{"remote://prep@alpha/%2Fsource", "remote://run@alpha/target", []string{"x"}, "invalid source_base"},
		{"file:///source", "remote://run@alpha/target", []string{"x"}, "local transfers are disabled"},
		{"remote://prep@alpha/source", "file:///target", []string{"x"}, "local transfers are disabled"},
		{"file:///source", "file:///target", []string{"x"}, "at least one remote endpoint"},
		{"remote://prep@alpha/source", "remote://prep@alpha/source/", []string{"x"}, "overlap in the same instance"},
		{"remote://prep@alpha/source", "remote://prep@alpha/source/child", []string{"."}, "overlap in the same instance"},
		{"remote://prep@alpha/source", "remote://run@alpha/target", []string{"../escape"}, ""},
	} {
		assertToolError(t, session, "remote_transfer",
			transferInput{SourceBase: test.source, TargetBase: test.target, Files: test.files}, test.want)
	}
	assertToolError(t, session, "remote_jobs", map[string]any{"target": ""}, "target must be")
}

func TestTransferPathsOverlap(t *testing.T) {
	for _, test := range []struct {
		source, target string
		files          []string
		want           bool
	}{
		{"/source", "/source-old", []string{"dir"}, false},
		{"/source", "/source/child", []string{"dir"}, false},
		{"/source", "/source/dir/subdir", []string{"dir"}, true},
		{"/source", "/source/subdir", []string{"dir", "subdir/dir"}, true},
		{"/source/child", "/source", []string{"."}, true},
		{"/", "/target", []string{"."}, true},
	} {
		if got := transferPathsOverlap(test.source, test.target, test.files); got != test.want {
			t.Errorf("transferPathsOverlap(%q, %q, %q) = %v, want %v", test.source, test.target, test.files, got, test.want)
		}
	}
}

func TestTransferPOSIXArguments(t *testing.T) {
	prefix := []string{"ssh", "-T", "host", "farexec"}
	d := discovery{remotes: map[string]remoteConfig{"alpha": {Command: prefix, Escape: "posix"}}}
	base := resource.URI{Remote: "alpha", Instance: "prep", Path: "/it's $data"}
	files := []string{"-first", "a' b", "*.csv"}
	for _, test := range []struct {
		push, overwrite bool
		args            []string
	}{
		{false, false, []string{"'pull'", "'--instance'", "'prep'", "'--base'", `'/it'\''s $data'`, "'--'", "'-first'", `'a'\'' b'`, "'*.csv'"}},
		{true, false, []string{"'push'", "'--instance'", "'prep'", "'--base'", `'/it'\''s $data'`}},
		{true, true, []string{"'push'", "'--instance'", "'prep'", "'--base'", `'/it'\''s $data'`, "'--overwrite'"}},
	} {
		cmd, err := d.transferCommand(base, files, test.push, test.overwrite)
		want := append(slices.Clone(prefix), test.args...)
		if err != nil || !slices.Equal(cmd.Args, want) {
			t.Fatalf("command = %v, want %q (%v)", cmd, want, err)
		}
	}
}
