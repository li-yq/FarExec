//go:build linux

package main

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type localFileEntry struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	URI  string `json:"uri"`
}

type localFilePage struct {
	Kind       string           `json:"kind"`
	Content    string           `json:"content"`
	Version    string           `json:"version"`
	Offset     int              `json:"offset"`
	Count      int              `json:"count"`
	Truncated  bool             `json:"truncated"`
	NextOffset int              `json:"next_offset"`
	Entries    []localFileEntry `json:"entries"`
}

type localFileChange struct {
	Version       string `json:"version"`
	Diff          string `json:"diff"`
	DryRun        bool   `json:"dry_run"`
	DiffTruncated bool   `json:"diff_truncated"`
}

func TestMCPLocalFilePathsAndPages(t *testing.T) {
	connect, hostFile := localGatewayFixture(t)
	gateway := connect()
	createLocalFileInstance(t, gateway)
	config := filepath.Join(filepath.Dir(hostFile), ".config", "farexec", "executor.toml")
	if err := run(gateway.ctx, []string{"exec", "--config", config, "run", "--", "sh", "-ec", `
mkdir docs
touch docs/z.txt
printf 'first\r\nsecond\r\nlast' >'docs/a #1%2F.txt'`}); err != nil {
		t.Fatalf("farexec exec: %v", err)
	}

	const dir = localTarget + "/workspace/docs"
	const path = dir + "/a%20%231%252F.txt"
	first := localResult[localFilePage](t, gateway, "remote_read", map[string]any{"path": path, "limit": 1})
	if first.Kind != "file" || first.Offset != 1 || first.Count != 1 || !first.Truncated || first.NextOffset != 2 ||
		first.Content != "first\r\n" || first.Version == "" {
		t.Fatalf("first file page: %+v", first)
	}
	last := localResult[localFilePage](t, gateway, "remote_read", map[string]any{"path": path, "offset": first.NextOffset, "limit": 2})
	if last.Kind != "file" || last.Offset != 2 || last.Count != 2 || last.Truncated || last.NextOffset != 0 ||
		last.Content != "second\r\nlast" || last.Version != first.Version {
		t.Fatalf("last file page: %+v", last)
	}

	const written = "MCP text\n"
	created := localResult[localFileChange](t, gateway, "remote_write", map[string]any{"path": dir + "/m/note.txt", "content": written})
	assertLocalFile(t, gateway, dir+"/m/note.txt", written, created.Version)
	assertLocalFileJob(t, gateway, `set -e
cd /workspace/docs
printf 'job text\n' >z.txt
cat 'a #1%2F.txt' m/note.txt`, "first\r\nsecond\r\nlast"+written)

	page := localResult[localFilePage](t, gateway, "remote_read", map[string]any{"path": dir, "limit": 2})
	if want := []localFileEntry{{Name: "a #1%2F.txt", Kind: "file", URI: path}, {Name: "m", Kind: "dir", URI: dir + "/m"}}; page.Kind != "dir" ||
		page.Offset != 1 || page.Count != 2 || !page.Truncated || page.NextOffset != 3 || !slices.Equal(page.Entries, want) {
		t.Fatalf("first directory page: %+v, want entries %+v", page, want)
	}
	next := localResult[localFilePage](t, gateway, "remote_read", map[string]any{"path": dir, "offset": page.NextOffset})
	if want := []localFileEntry{{Name: "z.txt", Kind: "file", URI: dir + "/z.txt"}}; next.Kind != "dir" ||
		next.Offset != 3 || next.Count != 1 || next.Truncated || next.NextOffset != 0 || !slices.Equal(next.Entries, want) {
		t.Fatalf("last directory page: %+v, want entries %+v", next, want)
	}
	assertLocalFile(t, gateway, page.Entries[0].URI, first.Content+last.Content, first.Version)
	jobFile := localResult[localFilePage](t, gateway, "remote_read", map[string]any{"path": next.Entries[0].URI})
	if jobFile.Kind != "file" || jobFile.Content != "job text\n" || jobFile.Version == "" {
		t.Fatalf("file from job: %+v", jobFile)
	}
	updated := localResult[localFileChange](t, gateway, "remote_write", map[string]any{
		"path": path, "content": "first\r\nsecond\r\nnew tail", "expected_version": first.Version,
	})
	newPage := localResult[localFilePage](t, gateway, "remote_read", map[string]any{"path": path, "limit": 1})
	if newPage.Content != first.Content || newPage.Version == "" || newPage.Version == first.Version || newPage.Version != updated.Version {
		t.Fatalf("first page after changing the last line: %+v, previous version %q, write version %q", newPage, first.Version, updated.Version)
	}
}

func TestMCPLocalFileEdits(t *testing.T) {
	connect, _ := localGatewayFixture(t)
	gateway := connect()
	createLocalFileInstance(t, gateway)
	assertLocalFileJob(t, gateway, "set -e\ntouch edit.txt\nchmod 751 edit.txt", "")

	const path = localTarget + "/workspace/edit.txt"
	const original = "alpha\r\nbeta\r\nrepeat\r\nrepeat\r\n"
	const modified = "ALPHA\r\nrepeat\r\nrepeat\r\n"
	base := localResult[localFileChange](t, gateway, "remote_write", map[string]any{"path": path, "content": original})
	replace := map[string]string{"oldText": "alpha\r\n", "newText": "ALPHA\r\n"}
	remove := map[string]string{"oldText": "beta\r\n", "newText": ""}
	args := map[string]any{"path": path, "edits": []map[string]string{replace, remove}, "expected_version": base.Version, "dry_run": true}
	preview := localResult[localFileChange](t, gateway, "remote_edit", args)
	if !preview.DryRun || preview.Diff == "" || preview.DiffTruncated || preview.Version == "" || preview.Version == base.Version {
		t.Fatalf("edit preview: %+v, base version %q", preview, base.Version)
	}
	assertLocalFile(t, gateway, path, original, base.Version)

	for _, test := range []struct {
		name, tool string
		args       map[string]any
	}{
		{"stale write", "remote_write", map[string]any{"content": "stale", "expected_version": preview.Version}},
		{"stale edit", "remote_edit", map[string]any{"edits": []map[string]string{replace}, "expected_version": preview.Version}},
		{"overlap", "remote_edit", map[string]any{"edits": []map[string]string{replace, {"oldText": "ha\r\nbeta", "newText": "overlap"}}}},
		{"ambiguous", "remote_edit", map[string]any{"edits": []map[string]string{replace, {"oldText": "repeat", "newText": "ambiguous"}}}},
		{"missing content", "remote_write", map[string]any{}},
		{"null content", "remote_write", map[string]any{"content": nil}},
		{"missing newText", "remote_edit", map[string]any{"edits": []map[string]any{{"oldText": "beta\r\n"}}}},
		{"null newText", "remote_edit", map[string]any{"edits": []map[string]any{{"oldText": "beta\r\n", "newText": nil}}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.args["path"] = path
			assertLocalFileError(t, gateway, test.tool, test.args)
			assertLocalFile(t, gateway, path, original, base.Version)
		})
	}

	args["dry_run"] = false
	applied := localResult[localFileChange](t, gateway, "remote_edit", args)
	if applied.DryRun || applied.Diff == "" || applied.DiffTruncated || applied.Version != preview.Version {
		t.Fatalf("applied edit: %+v, preview version %q", applied, preview.Version)
	}
	assertLocalFile(t, gateway, path, modified, preview.Version)
	assertLocalFileJob(t, gateway, `stat -c '%a' /workspace/edit.txt`, "751\n")

	empty := localResult[localFileChange](t, gateway, "remote_write", map[string]any{"path": path, "content": "", "expected_version": applied.Version})
	if empty.Version == applied.Version {
		t.Fatalf("empty overwrite retained version %q", empty.Version)
	}
	assertLocalFile(t, gateway, path, "", empty.Version)
}

func TestMCPLocalFileIsolationAndArchive(t *testing.T) {
	connect, _ := localGatewayFixture(t)
	gateway := connect()
	createLocalFileInstance(t, gateway)
	const workspace = localTarget + "/workspace"
	const path = workspace + "/value"
	const content = "persistent\n"
	base := localResult[localFileChange](t, gateway, "remote_write", map[string]any{"path": path, "content": content})
	assertLocalFileJob(t, gateway, "set -e\nln -s value link\nln -s /tmp temporary", "")

	root := localResult[localFilePage](t, gateway, "remote_read", map[string]any{"path": localTarget + "/"})
	if root.Kind != "dir" || !slices.Contains(root.Entries, localFileEntry{Name: "workspace", Kind: "dir", URI: workspace}) {
		t.Fatalf("sandbox root listing: %+v", root)
	}
	entries := localResult[localFilePage](t, gateway, "remote_read", map[string]any{"path": workspace})
	if entries.Kind != "dir" || !slices.ContainsFunc(entries.Entries, func(entry localFileEntry) bool {
		return entry.Name == "link" && entry.Kind == "symlink"
	}) {
		t.Fatalf("workspace listing: %+v", entries)
	}
	for _, invalid := range []string{workspace, workspace + "/link", workspace + "/temporary/value", localTarget + "/tmp/value"} {
		assertLocalFileError(t, gateway, "remote_write", map[string]any{"path": invalid, "content": "changed"})
	}
	edits := []map[string]string{{"oldText": "persistent", "newText": "changed"}}
	assertLocalFileError(t, gateway, "remote_edit", map[string]any{"path": workspace + "/link", "edits": edits})
	assertLocalFileJob(t, gateway, "test -L /workspace/link", "")
	assertLocalFile(t, gateway, path, content, base.Version)

	archived := localResult[localInstanceResult](t, gateway, "remote_instance_archive", map[string]any{"target": localTarget})
	if !archived.Archived || archived.URI != localTarget {
		t.Fatalf("archive result: %+v", archived)
	}
	assertLocalFileError(t, gateway, "remote_write", map[string]any{"path": path, "content": "changed", "expected_version": base.Version})
	for _, dryRun := range []bool{false, true} {
		assertLocalFileError(t, gateway, "remote_edit", map[string]any{"path": path, "edits": edits, "expected_version": base.Version, "dry_run": dryRun})
	}
	assertLocalFile(t, gateway, path, content, base.Version)
}

func TestMCPLocalFileWriteRace(t *testing.T) {
	connect, _ := localGatewayFixture(t)
	first, second := connect(), connect()
	createLocalFileInstance(t, first)
	const path = localTarget + "/workspace/race.txt"
	base := localResult[localFileChange](t, first, "remote_write", map[string]any{"path": path, "content": "initial"})
	assertLocalFile(t, second, path, "initial", base.Version)

	type attempt struct {
		content string
		result  *mcp.CallToolResult
		err     error
	}
	ready, start := make(chan struct{}), make(chan struct{})
	done := make(chan attempt, 2)
	for content, gateway := range map[string]localTestGateway{"first writer": first, "second writer": second} {
		go func() {
			ready <- struct{}{}
			<-start
			result, err := gateway.session.CallTool(gateway.ctx, &mcp.CallToolParams{
				Name:      "remote_write",
				Arguments: map[string]any{"path": path, "content": content, "expected_version": base.Version},
			})
			done <- attempt{content: content, result: result, err: err}
		}()
	}
	<-ready
	<-ready
	close(start)
	a, b := <-done, <-done
	if a.err != nil || b.err != nil || a.result == nil || b.result == nil || a.result.IsError == b.result.IsError {
		t.Fatalf("expected one successful write and one tool error: first=%+v (%v), second=%+v (%v)", a.result, a.err, b.result, b.err)
	}
	if a.result.IsError {
		a = b
	}
	fields, _ := a.result.StructuredContent.(map[string]any)
	version, _ := fields["version"].(string)
	if version == base.Version {
		t.Fatalf("winning write retained version %q", version)
	}
	assertLocalFile(t, first, path, a.content, version)
}

func createLocalFileInstance(t *testing.T, gateway localTestGateway) {
	t.Helper()
	localResult[localInstanceResult](t, gateway, "remote_instance_create", map[string]any{"target": localRemote, "name": "run"})
}

func assertLocalFile(t *testing.T, gateway localTestGateway, path, content, version string) {
	t.Helper()
	got := localResult[localFilePage](t, gateway, "remote_read", map[string]any{"path": path})
	if got.Kind != "file" || got.Content != content || got.Version == "" || got.Version != version || got.Truncated {
		t.Fatalf("read %s: %+v, want content %q at version %q", path, got, content, version)
	}
}

func assertLocalFileJob(t *testing.T, gateway localTestGateway, command, output string) {
	t.Helper()
	job := startLocalJob(t, gateway, command, nil)
	result := finishLocalJob(t, gateway, job.Job, job.NextCursor)
	if result.Status != "exited" || result.ExitCode == nil || *result.ExitCode != 0 || result.Output != output {
		t.Fatalf("job result: %+v, want output %q", result, output)
	}
}

func assertLocalFileError(t *testing.T, gateway localTestGateway, name string, args map[string]any) {
	t.Helper()
	if got := gateway.call(t, name, args); !got.IsError {
		t.Fatalf("%s: expected tool error, got %+v", name, got)
	}
}
