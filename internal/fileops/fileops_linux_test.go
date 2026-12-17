package fileops

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

func call(t *testing.T, method, path string, args map[string]any) (any, error) {
	t.Helper()
	p := map[string]any{"instance": "test-1", "path": path}
	for key, value := range args {
		p[key] = value
	}
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return Handle(method, raw)
}

func invoke[R any](t *testing.T, method, path string, args map[string]any) R {
	t.Helper()
	result, err := call(t, method, path, args)
	if err != nil {
		t.Fatal(err)
	}
	got, ok := result.(R)
	if !ok {
		t.Fatalf("unexpected result type %T", result)
	}
	return got
}

func reject(t *testing.T, method, path string, args map[string]any, message string) {
	t.Helper()
	_, err := call(t, method, path, args)
	if err == nil || !strings.Contains(err.Error(), message) || strings.Contains(err.Error(), path) {
		t.Fatalf("got error %v, want a safe error containing %q", err, message)
	}
}

func prepare(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0640); err != nil {
		t.Fatal(err)
	}
}

func checkContent(t *testing.T, path, want string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != want {
		t.Fatalf("unexpected file content (%d bytes, want %d), error %v", len(got), len(want), err)
	}
}

func TestReadTextPages(t *testing.T) {
	path := filepath.Join(t.TempDir(), "解码 #%")
	prepare(t, path, "α\r\n\nlast\r")
	first := invoke[readResult](t, "fs.read", path, map[string]any{"limit": 2})
	if first.Kind != "file" || first.Content != "α\r\n\n" || first.Offset != 1 || first.Count != 2 || !first.Truncated || first.NextOffset != 3 || first.Version == "" || len(first.Entries) != 0 {
		t.Fatalf("first page: %+v", first)
	}
	second := invoke[readResult](t, "fs.read", path, map[string]any{"offset": first.NextOffset})
	if second.Content != "last\r" || second.Count != 1 || second.Offset != 3 || second.Truncated || second.NextOffset != 0 || second.Version != first.Version {
		t.Fatalf("second page: %+v", second)
	}
	prepare(t, path, "α\r\n\nchanged\n")
	changed := invoke[readResult](t, "fs.read", path, map[string]any{"limit": 2})
	if changed.Version == first.Version || changed.Content != first.Content {
		t.Fatal("an edit outside the page must change its file version")
	}
	end := invoke[readResult](t, "fs.read", path, map[string]any{"offset": 4})
	if end.Content != "" || end.Count != 0 || end.Offset != 4 || end.Truncated || end.Version != changed.Version {
		t.Fatalf("past end: %+v", end)
	}
	encoded, err := json.Marshal(end)
	if err != nil || strings.Contains(string(encoded), `"next_offset"`) || !strings.Contains(string(encoded), `"entries":[]`) {
		t.Fatalf("past end JSON: %s, %v", encoded, err)
	}
	prepare(t, path, "")
	empty := invoke[readResult](t, "fs.read", path, nil)
	if empty.Count != 0 || empty.Truncated || empty.Version == "" || empty.Version == changed.Version {
		t.Fatalf("empty file: %+v", empty)
	}
}

func TestReadLimitsAndNonText(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	prepare(t, path, strings.Repeat("line\n", defaultLimit+1))
	page := invoke[readResult](t, "fs.read", path, nil)
	if page.Count != defaultLimit || !page.Truncated || page.NextOffset != defaultLimit+1 {
		t.Fatalf("default page count %d, truncated %v, next %d", page.Count, page.Truncated, page.NextOffset)
	}
	line := strings.Repeat("é", maxPage/2-1) + "\r\n"
	prepare(t, path, strings.Repeat(line, maxText/maxPage))
	page = invoke[readResult](t, "fs.read", path, nil)
	if page.Content != line || page.Count != 1 || !page.Truncated || page.NextOffset != 2 {
		t.Fatalf("byte-limited page length %d, count %d, next %d", len(page.Content), page.Count, page.NextOffset)
	}
	for _, tt := range []struct{ name, data, message string }{
		{"long line", strings.Repeat("x", maxPage) + "\n", "line exceeds"},
		{"large file", strings.Repeat(line, maxText/maxPage) + "x", "512 KiB"},
		{"NUL", "first\nsecond\x00", "UTF-8"},
		{"invalid UTF-8", "first\n\xff", "UTF-8"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			prepare(t, path, tt.data)
			reject(t, "fs.read", path, map[string]any{"limit": 1}, tt.message)
		})
	}
	fifo := filepath.Join(dir, "fifo")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	reject(t, "fs.read", fifo, nil, "regular file or directory")
	reject(t, "fs.read", filepath.Join(dir, "missing"), nil, "does not exist")
}

func TestReadDirectory(t *testing.T) {
	dir := t.TempDir()
	name := "a #1%.txt"
	prepare(t, filepath.Join(dir, name), "hello")
	if err := os.Mkdir(filepath.Join(dir, "m subdir"), 0700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "r link")
	if err := os.Symlink(name, link); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(dir, "z fifo"), 0600); err != nil {
		t.Fatal(err)
	}
	first := invoke[readResult](t, "fs.read", dir, map[string]any{"limit": 2})
	if first.Kind != "dir" || first.Content != "" || first.Version != "" || first.Offset != 1 || first.Count != 2 || !first.Truncated || first.NextOffset != 3 ||
		!reflect.DeepEqual(first.Entries, []entry{{name, "file"}, {"m subdir", "dir"}}) {
		t.Fatalf("first directory page: %+v", first)
	}
	second := invoke[readResult](t, "fs.read", dir, map[string]any{"offset": first.NextOffset})
	if second.Count != 2 || second.Truncated || second.NextOffset != 0 || !reflect.DeepEqual(second.Entries, []entry{{"r link", "symlink"}, {"z fifo", "other"}}) {
		t.Fatalf("second directory page: %+v", second)
	}
	linked := invoke[readResult](t, "fs.read", link, nil)
	if linked.Kind != "file" || linked.Content != "hello" {
		t.Fatalf("symlink read: %+v", linked)
	}
}

func TestReadDirectoryByteBudget(t *testing.T) {
	dir := t.TempDir()
	const files = 120
	for i := range files {
		name := fmt.Sprintf("%03d%s", i, strings.Repeat("\x01", 225))
		prepare(t, filepath.Join(dir, name), "")
	}
	first := invoke[readResult](t, "fs.read", dir, nil)
	encoded, err := json.Marshal(first.Entries)
	if err != nil || len(encoded) > maxPage || !first.Truncated || first.Count == 0 || first.NextOffset != first.Count+1 {
		t.Fatalf("directory page size %d, count %d, next %d, error %v", len(encoded), first.Count, first.NextOffset, err)
	}
	last := invoke[readResult](t, "fs.read", dir, map[string]any{"offset": first.NextOffset})
	if last.Truncated || first.Count+last.Count != files || first.Entries[first.Count-1].Name >= last.Entries[0].Name {
		t.Fatalf("unexpected continuation of directory listing: %d + %d", first.Count, last.Count)
	}
}

func TestStrictParams(t *testing.T) {
	t.Chdir(t.TempDir())
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cwd, "file")
	prepare(t, path, "a")
	quoted, err := json.Marshal(path)
	if err != nil {
		t.Fatal(err)
	}
	base := `{"instance":"i","path":` + string(quoted)
	for _, tt := range []struct{ name, method, raw string }{
		{"null params", "fs.read", `null`},
		{"array params", "fs.read", `[]`},
		{"missing instance", "fs.read", `{"path":` + string(quoted) + `}`},
		{"invalid instance", "fs.read", `{"instance":"../i","path":` + string(quoted) + `}`},
		{"relative path", "fs.read", `{"instance":"i","path":"file"}`},
		{"path traversal", "fs.read", `{"instance":"i","path":"/tmp/../file"}`},
		{"NUL path", "fs.read", `{"instance":"i","path":"/file\u0000"}`},
		{"uppercase field", "fs.read", `{"instance":"i","Path":` + string(quoted) + `}`},
		{"wrong field", "fs.read", base + `,"dry_run":false}`},
		{"duplicate field", "fs.read", base + `,"o\u0066fset":1,"offset":2}`},
		{"trailing data", "fs.read", base + `}{}`},
		{"zero offset", "fs.read", base + `,"offset":0}`},
		{"negative limit", "fs.read", base + `,"limit":-1}`},
		{"fractional limit", "fs.read", base + `,"limit":1.5}`},
		{"null limit", "fs.read", base + `,"limit":null}`},
		{"missing content", "fs.write", base + `}`},
		{"null content", "fs.write", base + `,"content":null}`},
		{"wrong content type", "fs.write", base + `,"content":0}`},
		{"invalid JSON UTF-8", "fs.write", base + `,"content":"` + "\xff" + `"}`},
		{"unpaired high surrogate", "fs.write", base + `,"content":"\uD800"}`},
		{"unpaired low surrogate", "fs.write", base + `,"content":"\udc00"}`},
		{"mispaired surrogate", "fs.write", base + `,"content":"\uD800\u00E9"}`},
		{"null expected version", "fs.write", base + `,"content":"","expected_version":null}`},
		{"unknown method", "fs.other", base + `}`},
		{"missing edits", "fs.edit", base + `}`},
		{"empty edits", "fs.edit", base + `,"edits":[]}`},
		{"null edits", "fs.edit", base + `,"edits":null}`},
		{"null edit", "fs.edit", base + `,"edits":[null]}`},
		{"missing newText", "fs.edit", base + `,"edits":[{"oldText":"a"}]}`},
		{"null newText", "fs.edit", base + `,"edits":[{"oldText":"a","newText":null}]}`},
		{"empty oldText", "fs.edit", base + `,"edits":[{"oldText":"","newText":"a"}]}`},
		{"wrong edit field", "fs.edit", base + `,"edits":[{"oldText":"a","newText":"","new_text":""}]}`},
		{"duplicate edit field", "fs.edit", base + `,"edits":[{"oldText":"a","newText":"","newText":""}]}`},
		{"null dry run", "fs.edit", base + `,"edits":[],"dry_run":null}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Handle(tt.method, json.RawMessage(tt.raw)); err == nil || strings.Contains(err.Error(), path) {
				t.Fatalf("expected safe parameter error, got %v", err)
			}
		})
	}
	checkContent(t, path, "a")
	if _, err := Handle("fs.write", json.RawMessage(base+`,"content":"\uD83D\uDE00\\uD800"}`)); err != nil {
		t.Fatal(err)
	}
	checkContent(t, path, "😀\\uD800")
}

func TestWriteVersionsPermissionsAndAtomicReplacement(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	path := filepath.Join(dir, "a", "b", "file")
	created := invoke[writeResult](t, "fs.write", path, map[string]any{"content": "before\r\n"})
	read := invoke[readResult](t, "fs.read", path, nil)
	if created.Version == "" || created.Version != read.Version || read.Content != "before\r\n" {
		t.Fatalf("created: %+v, read: %+v", created, read)
	}
	if err := os.Chmod(path, 0751); err != nil {
		t.Fatal(err)
	}
	old, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	reject(t, "fs.write", path, map[string]any{"content": "", "expected_version": "stale"}, "version")
	checkContent(t, path, "before\r\n")
	replaced := invoke[writeResult](t, "fs.write", path, map[string]any{"content": "", "expected_version": created.Version})
	checkContent(t, path, "")
	if replaced.Version == created.Version || replaced.Version != invoke[readResult](t, "fs.read", path, nil).Version {
		t.Fatalf("unexpected replacement version %q", replaced.Version)
	}
	previous, err := io.ReadAll(old)
	if err != nil || string(previous) != "before\r\n" {
		t.Fatalf("staged write affected existing reader: %q, %v", previous, err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0751 {
		t.Fatalf("replacement mode: %v, %v", info, err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 || entries[0].Name() != "file" {
		t.Fatalf("directory after replacement: %v, %v", entries, err)
	}
	max := strings.Repeat("a\n", maxText/2)
	invoke[writeResult](t, "fs.write", path, map[string]any{"content": max, "expected_version": replaced.Version})
	checkContent(t, path, max)
}

func TestWriteConfinementAndValidation(t *testing.T) {
	base := t.TempDir()
	workdir := filepath.Join(base, "workspace")
	if err := os.Mkdir(workdir, 0700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(workdir)
	meta := filepath.Join(base, "metadata.json")
	prepare(t, meta, "metadata")
	read := invoke[readResult](t, "fs.read", meta, nil)
	if read.Content != "metadata" {
		t.Fatalf("read outside workdir: %+v", read)
	}
	valid := map[string]any{"content": "changed"}
	for _, path := range []string{meta, workdir, workdir + "-other/file", filepath.Join(workdir, "new") + "/"} {
		reject(t, "fs.write", path, valid, "persistent workdir")
	}
	for name, target := range map[string]string{"escape-relative": "..", "escape-absolute": base, "file-link": meta, "dangling": "missing"} {
		if err := os.Symlink(target, filepath.Join(workdir, name)); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"escape-relative", "escape-absolute"} {
		reject(t, "fs.write", filepath.Join(workdir, name, "metadata.json"), valid, "persistent workdir")
		reject(t, "fs.write", filepath.Join(workdir, name, "nested", "file"), valid, "persistent workdir")
	}
	for _, name := range []string{"file-link", "dangling"} {
		path := filepath.Join(workdir, name)
		reject(t, "fs.write", path, valid, "regular file")
		reject(t, "fs.edit", path, editArgs("metadata", "changed"), "regular file")
	}
	checkContent(t, meta, "metadata")
	if _, err := os.Stat(filepath.Join(base, "nested")); !os.IsNotExist(err) {
		t.Fatalf("unexpected path outside workdir: %v", err)
	}
	if err := os.Mkdir(filepath.Join(workdir, "real"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real", filepath.Join(workdir, "internal-link")); err != nil {
		t.Fatal(err)
	}
	invoke[writeResult](t, "fs.write", filepath.Join(workdir, "internal-link", "inner", "file"), valid)
	checkContent(t, filepath.Join(workdir, "real", "inner", "file"), "changed")

	fifo := filepath.Join(workdir, "fifo")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	reject(t, "fs.write", fifo, valid, "regular file")
	reject(t, "fs.write", filepath.Join(fifo, "child"), valid, "parent")
	reject(t, "fs.edit", fifo, editArgs("old", "new"), "regular file")
	reject(t, "fs.write", filepath.Join(workdir, "real"), valid, "regular file")
	missing := filepath.Join(workdir, "missing", "nested", "target")
	reject(t, "fs.write", missing, map[string]any{"content": "x\x00"}, "NUL")
	reject(t, "fs.write", missing, map[string]any{"content": strings.Repeat("a", maxText+1)}, "512 KiB")
	reject(t, "fs.write", missing, map[string]any{"content": "x", "expected_version": ""}, "version")
	reject(t, "fs.edit", missing, editArgs("a", ""), "does not exist")
	if _, err := os.Stat(filepath.Join(workdir, "missing")); !os.IsNotExist(err) {
		t.Fatalf("parents created before validation: %v", err)
	}
	invalid := filepath.Join(workdir, "invalid")
	prepare(t, invalid, "\xff")
	reject(t, "fs.write", invalid, valid, "UTF-8")
	reject(t, "fs.edit", invalid, editArgs("a", ""), "UTF-8")
	checkContent(t, invalid, "\xff")
}

func editArgs(old, replacement string) map[string]any {
	return map[string]any{"edits": []map[string]string{{"oldText": old, "newText": replacement}}}
}

func TestEditPreviewAndApply(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	path := filepath.Join(dir, "file")
	const original = "α\r\nfirst\r\nsecond\nlast"
	const projected = "α\r\nsecond\r\n!\nlast"
	prepare(t, path, original)
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	initial := invoke[readResult](t, "fs.read", path, nil)
	args := map[string]any{
		"edits": []map[string]string{
			{"oldText": "second", "newText": "!"},
			{"oldText": "first", "newText": "second"},
		},
		"expected_version": initial.Version,
		"dry_run":          true,
	}
	preview := invoke[editResult](t, "fs.edit", path, args)
	if !preview.DryRun || preview.Diff == "" || preview.DiffTruncated || preview.Version == initial.Version {
		t.Fatalf("preview: %+v", preview)
	}
	checkContent(t, path, original)
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(before, after) || !after.ModTime().Equal(before.ModTime()) {
		t.Fatalf("preview changed file metadata: %v, %v", after, err)
	}
	delete(args, "dry_run")
	applied := invoke[editResult](t, "fs.edit", path, args)
	if applied.DryRun || applied.Version != preview.Version || applied.Diff != preview.Diff || applied.Version != invoke[readResult](t, "fs.read", path, nil).Version {
		t.Fatalf("applied: %+v, preview: %+v", applied, preview)
	}
	checkContent(t, path, projected)
	reject(t, "fs.edit", path, args, "version")
	invoke[editResult](t, "fs.edit", path, editArgs("!\nlast", ""))
	checkContent(t, path, "α\r\nsecond\r\n")
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != before.Mode().Perm() {
		t.Fatalf("edit mode: %v, %v", info, err)
	}
	unchanged := invoke[editResult](t, "fs.edit", path, editArgs("second", "second"))
	if unchanged.Diff != "" || unchanged.Version != invoke[readResult](t, "fs.read", path, nil).Version {
		t.Fatalf("unchanged: %+v", unchanged)
	}
}

func TestEditRejectsWholeBatch(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	path := filepath.Join(dir, "file")
	const original = "abc aaa\r\nlast"
	prepare(t, path, original)
	for _, tt := range []struct{ name, old, new, message string }{
		{"overlapping occurrences", "aa", "!", "exactly once"},
		{"intersecting edits", "bc", "!", "overlap"},
		{"duplicate edits", "abc", "!", "overlap"},
		{"cannot match output of another edit", "generated", "!", "not found"},
		{"no newline normalization", "aaa\nlast", "!", "not found"},
		{"invalid replacement", "last", "NUL\x00", "NUL"},
		{"projected file too large", "last", strings.Repeat("x", maxText), "512 KiB"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			args := map[string]any{"edits": []map[string]string{
				{"oldText": "abc", "newText": "generated"},
				{"oldText": tt.old, "newText": tt.new},
			}}
			reject(t, "fs.edit", path, args, tt.message)
			checkContent(t, path, original)
		})
	}
	reject(t, "fs.edit", filepath.Join(dir, "missing"), map[string]any{
		"edits": []map[string]string{{"oldText": "abc", "newText": ""}}, "expected_version": "stale", "dry_run": true,
	}, "version")
}

func TestEditDiffTruncation(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	path := filepath.Join(dir, "file")
	prepare(t, path, "a")
	newText := strings.Repeat("汉", maxDiff)
	args := editArgs("a", newText)
	args["dry_run"] = true
	preview := invoke[editResult](t, "fs.edit", path, args)
	if !preview.DiffTruncated || !preview.DryRun || len(preview.Diff) > maxDiff || !utf8.ValidString(preview.Diff) ||
		!strings.Contains(strings.ToLower(preview.Diff), "truncat") {
		t.Fatalf("invalid truncated diff: %d bytes, truncated %v", len(preview.Diff), preview.DiffTruncated)
	}
	checkContent(t, path, "a")
	delete(args, "dry_run")
	result := invoke[editResult](t, "fs.edit", path, args)
	if result.Version != preview.Version || result.Diff != preview.Diff || !result.DiffTruncated {
		t.Fatal("committed result differs from preview")
	}
	checkContent(t, path, newText)
}
