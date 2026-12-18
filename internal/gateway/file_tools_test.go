package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"farexec/internal/resource"
	"farexec/internal/rpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestRemoteReadRouting(t *testing.T) {
	const root = "remote://Prep@beta/"
	const file = root + "a%20%231%25%3F%5C%0A%E6%96%87%252F.txt"
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"beta": {}}, timeout: time.Second,
	}, map[string]testHandler{
		"beta": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			if method != "fs.read" {
				t.Errorf("unexpected RPC method %s", method)
			}
			var p fileParams
			if err := json.Unmarshal(params, &p); err != nil {
				return nil, err
			}
			switch p.Path {
			case "/":
				checkParams(t, params, `{"instance":"Prep","path":"/","offset":2,"limit":4}`)
				next := 6
				return fileReadResult{Kind: "dir", Offset: 2, Count: 4, Truncated: true, NextOffset: &next, Entries: []fileEntry{
					{Name: "a #1%?\\\n文%2F.txt", Kind: "file", URI: "file:///unexpected"},
					{Name: "b", Kind: "dir"},
					{Name: "c", Kind: "symlink"},
					{Name: "d", Kind: "other"},
				}}, nil
			case "/a #1%?\\\n文%2F.txt":
				checkParams(t, params, `{"instance":"Prep","path":"/a #1%?\\\n文%2F.txt"}`)
				return fileReadResult{Kind: "file", Content: "one\r\ntwo\nthree", Version: "snapshot", Offset: 1, Count: 3}, nil
			case "/invalid":
				return fileReadResult{Kind: "dir", Offset: 1, Count: 1, Entries: []fileEntry{{Name: "../private", Kind: "file"}}}, nil
			default:
				t.Errorf("unexpected read path %q", p.Path)
				return nil, rpc.ErrMethodNotFound
			}
		},
	})
	listed := toolResult[fileReadResult](t, session, "remote_read", map[string]any{"path": root, "offset": 2, "limit": 4})
	if listed.Kind != "dir" || listed.Offset != 2 || listed.Count != 4 || !listed.Truncated || listed.NextOffset == nil || *listed.NextOffset != 6 || len(listed.Entries) != 4 {
		t.Fatalf("unexpected directory page: %+v", listed)
	}
	wantEntries := []fileEntry{
		{Name: "a #1%?\\\n文%2F.txt", Kind: "file", URI: file},
		{Name: "b", Kind: "dir", URI: root + "b"},
		{Name: "c", Kind: "symlink", URI: root + "c"},
		{Name: "d", Kind: "other", URI: root + "d"},
	}
	for i, want := range wantEntries {
		if listed.Entries[i] != want {
			t.Errorf("entry %d = %+v, want %+v", i, listed.Entries[i], want)
		}
	}
	read := toolResult[fileReadResult](t, session, "remote_read", map[string]any{"path": listed.Entries[0].URI})
	if read.Kind != "file" || read.Content != "one\r\ntwo\nthree" || read.Version != "snapshot" || read.Offset != 1 || read.Count != 3 || read.Truncated || read.NextOffset != nil || read.Entries == nil || len(read.Entries) != 0 {
		t.Fatalf("unexpected text page: %+v", read)
	}
	checkFileToolError(t, session, "remote_read", map[string]any{"path": root + "invalid"}, "invalid directory entry name", "private")
}

func TestRemoteReadNestedEntryURI(t *testing.T) {
	u := resource.URI{Remote: "alpha", Instance: "prep", Path: "/data/文 #1%/"}
	page := fileReadResult{Kind: "dir", Entries: []fileEntry{{Name: "%2e%2e", Kind: "file"}}}
	if err := page.setEntryURIs(u); err != nil {
		t.Fatal(err)
	}
	const want = "remote://prep@alpha/data/%E6%96%87%20%231%25/%252e%252e"
	if got := page.Entries[0].URI; got != want {
		t.Errorf("entry URI = %q, want %q", got, want)
	}
}

func TestRemoteFileMutations(t *testing.T) {
	const path = "remote://prep@alpha/workspace/a%20b"
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}}, timeout: time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			switch method {
			case "fs.write":
				checkParams(t, params, `{"instance":"prep","path":"/workspace/a b","content":"","expected_version":"base"}`)
				return fileWriteResult{Version: "written"}, nil
			case "fs.edit":
				checkParams(t, params, `{"instance":"prep","path":"/workspace/a b","edits":[{"oldText":"line\r\n","newText":""}],"expected_version":"base","dry_run":true}`)
				return fileEditResult{Version: "projected", Diff: "change preview", DryRun: true, DiffTruncated: true}, nil
			default:
				t.Errorf("unexpected RPC method %s", method)
				return nil, rpc.ErrMethodNotFound
			}
		},
	})
	written := toolResult[fileWriteResult](t, session, "remote_write", map[string]any{"path": path, "content": "", "expected_version": "base"})
	if written.Version != "written" {
		t.Fatalf("unexpected write result: %+v", written)
	}
	preview := toolResult[fileEditResult](t, session, "remote_edit", map[string]any{
		"path": path, "edits": []textEdit{{OldText: "line\r\n", NewText: ""}}, "expected_version": "base", "dry_run": true,
	})
	if preview.Version != "projected" || preview.Diff != "change preview" || !preview.DryRun || !preview.DiffTruncated {
		t.Fatalf("unexpected preview: %+v", preview)
	}
}

func TestRemoteFileValidation(t *testing.T) {
	const path = "remote://prep@alpha/workspace/test.txt"
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}}, timeout: time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, _ json.RawMessage) (any, error) {
			t.Errorf("invalid tool call reached %s", method)
			return nil, rpc.ErrMethodNotFound
		},
	})
	for _, uri := range []string{
		"file:///workspace/file", "remote://alpha", "remote://prep@alpha", "remote://prep@alpha/a%2Fb",
		"remote://prep@alpha/%2e%2e/file", "remote://prep@alpha/%00", "remote://prep@alpha/file?q=private",
		"remote://prep:private@alpha/file",
	} {
		checkFileToolError(t, session, "remote_read", map[string]any{"path": uri}, "absolute remote path URI", "private")
	}
	for _, tt := range []struct {
		name string
		args map[string]any
		want string
	}{
		{"remote_read", map[string]any{"path": path, "offset": 0}, "must be positive"},
		{"remote_read", map[string]any{"path": path, "limit": -1}, "must be positive"},
		{"remote_write", map[string]any{"path": path}, "content"},
		{"remote_write", map[string]any{"path": path, "content": nil}, "content"},
		{"remote_write", map[string]any{"path": path, "content": strings.Repeat("x", maxFileTextBytes+1)}, "512 KiB"},
		{"remote_edit", map[string]any{"path": path, "edits": []textEdit{}}, "at least one replacement"},
		{"remote_edit", map[string]any{"path": path, "edits": []textEdit{{}}}, "nonempty oldText"},
		{"remote_edit", map[string]any{"path": path, "edits": []map[string]any{{"oldText": "x"}}}, "newText"},
		{"remote_edit", map[string]any{"path": path, "edits": []map[string]any{{"oldText": "x", "newText": nil}}}, "newText"},
	} {
		checkFileToolError(t, session, tt.name, tt.args, tt.want, "private")
	}
}

func TestRemoteFileErrors(t *testing.T) {
	const path = "remote://prep@alpha/workspace/test.txt"
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}}, timeout: time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			if method == "fs.write" {
				var p struct {
					ExpectedVersion string `json:"expected_version"`
				}
				if err := json.Unmarshal(params, &p); err != nil {
					return nil, err
				}
				if p.ExpectedVersion == "stale" {
					return nil, rpc.PublicError("file version conflict")
				}
				return fileWriteResult{}, nil
			}
			return nil, errors.New("private executor detail")
		},
	})
	checkFileToolError(t, session, "remote_write", map[string]any{"path": path, "content": "x", "expected_version": "stale"}, "file version conflict", unknownOutcome)
	checkFileToolError(t, session, "remote_write", map[string]any{"path": path, "content": "x"}, unknownOutcome, "private")
	checkFileToolError(t, session, "remote_read", map[string]any{"path": path}, "remote RPC failed", unknownOutcome)
	args := map[string]any{"path": path, "edits": []textEdit{{OldText: "x", NewText: "y"}}}
	checkFileToolError(t, session, "remote_edit", args, unknownOutcome, "private")
	args["dry_run"] = true
	checkFileToolError(t, session, "remote_edit", args, "remote RPC failed", unknownOutcome)
}

func TestRemoteEditRejectsOversizedRPCRequestBeforeSending(t *testing.T) {
	const path = "remote://prep@alpha/workspace/test.txt"
	var calls atomic.Int32
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}}, timeout: 10 * time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, _ json.RawMessage) (any, error) {
			calls.Add(1)
			if method != "fs.edit" {
				t.Errorf("unexpected RPC method %s", method)
			}
			return fileEditResult{Version: "updated"}, nil
		},
	})
	args := map[string]any{"path": path, "edits": []textEdit{{
		// Each byte requires a six-byte JSON escape, despite each string fitting the text limit.
		OldText: strings.Repeat("\x01", maxFileTextBytes),
		NewText: strings.Repeat("\x02", maxFileTextBytes),
	}}}
	checkFileToolError(t, session, "remote_edit", args, "exceeds 4 MiB. Nothing was submitted. Reduce the request size and retry", unknownOutcome)
	if n := calls.Load(); n != 0 {
		t.Fatalf("oversized edit reached the handler: %d calls", n)
	}
	args["edits"] = []textEdit{{OldText: "x", NewText: "y"}}
	if result := toolResult[fileEditResult](t, session, "remote_edit", args); result.Version != "updated" || calls.Load() != 1 {
		t.Fatalf("small edit after overflow: result=%+v calls=%d", result, calls.Load())
	}
}

func checkFileToolError(t *testing.T, session *mcp.ClientSession, name string, args any, want, unwanted string) {
	t.Helper()
	result := callTool(t, session, name, args)
	if !result.IsError || len(result.Content) != 1 {
		t.Fatalf("%s did not return a tool error: %+v", name, result)
	}
	message := result.Content[0].(*mcp.TextContent).Text
	if !strings.Contains(message, want) || strings.Contains(message, unwanted) {
		t.Errorf("%s error = %q, want %q and no %q", name, message, want, unwanted)
	}
}
