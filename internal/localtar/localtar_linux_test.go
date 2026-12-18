package localtar

import (
	"archive/tar"
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestAllowedBaseAndMemberPaths(t *testing.T) {
	if _, _, err := allowedBase(nil, "/data"); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("empty roots error = %v, want disabled", err)
	}
	for _, test := range []struct {
		name  string
		roots []string
		base  string
		wantR string
		wantP string
		fail  bool
	}{
		{name: "exact root", roots: []string{"/data/"}, base: "/data/", wantR: "/data", wantP: "."},
		{name: "longest root", roots: []string{"/data", "/data/sub"}, base: "/data/sub/dir/", wantR: "/data/sub", wantP: "dir"},
		{name: "prefix boundary", roots: []string{"/data"}, base: "/database", fail: true},
		{name: "outside root", roots: []string{"/data"}, base: "/tmp/data", fail: true},
		{name: "relative base", roots: []string{"/data"}, base: "data/sub", fail: true},
		{name: "dotdot base", roots: []string{"/data"}, base: "/data/sub/../sub", fail: true},
		{name: "nul base", roots: []string{"/data"}, base: "/data/\x00", fail: true},
		{name: "relative root", roots: []string{"data"}, base: "/data", fail: true},
		{name: "dotdot root", roots: []string{"/data/../etc"}, base: "/etc", fail: true},
		{name: "nul root", roots: []string{"/data\x00"}, base: "/data", fail: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			root, rel, err := allowedBase(test.roots, test.base)
			if test.fail {
				if err == nil {
					t.Fatalf("allowedBase(%v, %q) = (%q, %q), want error", test.roots, test.base, root, rel)
				}
				return
			}
			if err != nil || root != test.wantR || rel != test.wantP {
				t.Fatalf("allowedBase(%v, %q) = (%q, %q, %v), want (%q, %q, nil)",
					test.roots, test.base, root, rel, err, test.wantR, test.wantP)
			}
		})
	}

	got, err := memberPaths([]string{"./a//b/", "a/b", ".", "-C", "--overwrite", "*.csv"})
	want := []string{"*.csv", "--overwrite", "-C", ".", "a/b"}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("memberPaths = (%q, %v), want %q", got, err, want)
	}
	for _, bad := range [][]string{nil, {}, {""}, {"/abs"}, {"../up"}, {"a/../b"}, {"a\x00b"}, {"ok", "a/../b"}} {
		if _, err := memberPaths(bad); err == nil {
			t.Errorf("memberPaths(%q) succeeded", bad)
		}
	}
}

func TestCommandSecurityAndCleanup(t *testing.T) {
	dir := t.TempDir()
	root := filepath.Join(dir, "root")
	outside := filepath.Join(dir, "outside")
	if err := os.MkdirAll(filepath.Join(root, "src", "sub"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outside, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "src", "ok.txt"), []byte("ok"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "src", "unselected.txt"), []byte("hide"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "symlink-base")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "src", "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "secret"), filepath.Join(root, "src", "sub", "filelink")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(outside, "secret"), filepath.Join(root, "src", "hardlink")); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(root, "src", "fifo"), 0600); err != nil {
		t.Fatal(err)
	}
	targetLink := filepath.Join(root, "dst-with-link")
	if err := os.Mkdir(targetLink, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(targetLink, "escape")); err != nil {
		t.Fatal(err)
	}
	targetFifo := filepath.Join(root, "dst-with-fifo")
	if err := os.Mkdir(targetFifo, 0700); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(targetFifo, "pipe"), 0600); err != nil {
		t.Fatal(err)
	}

	assertNoLeakedFDs := func(fn func()) {
		t.Helper()
		before := openFDCount(t)
		fn()
		if got := openFDCount(t); got != before {
			t.Fatalf("open FD count changed from %d to %d", before, got)
		}
		entries, err := os.ReadDir("/proc/self/fd")
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if target, err := os.Readlink(filepath.Join("/proc/self/fd", e.Name())); err == nil && strings.HasPrefix(target, dir) {
				t.Fatalf("leaked FD %s -> %s", e.Name(), target)
			}
		}
	}

	// Push accepts nil files and still guards against symlinks/special files.
	assertNoLeakedFDs(func() {
		cmd, err := Command([]string{root}, filepath.Join(root, "dst-ok"), nil, true, false)
		if err != nil {
			t.Fatalf("push with nil files failed: %v", err)
		}
		closeExtraFiles(cmd)
	})

	// Named pull must not bind base as /data.
	assertNoLeakedFDs(func() {
		cmd, err := Command([]string{root}, filepath.Join(root, "src"), []string{"ok.txt"}, false, false)
		if err != nil {
			t.Fatalf("named pull failed: %v", err)
		}
		if slices.Contains(cmd.Args, "/data") {
			closeExtraFiles(cmd)
			t.Fatalf("named pull exposed parent /data: %v", cmd.Args)
		}
		closeExtraFiles(cmd)
	})

	// Rejections and FD cleanup on errors (including partial member loops).
	symlinkRoot := filepath.Join(dir, "root-link")
	if err := os.Symlink(root, symlinkRoot); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		roots []string
		base  string
		files []string
		push  bool
	}{
		{"symlink root", []string{symlinkRoot}, filepath.Join(symlinkRoot, "src"), []string{"ok.txt"}, false},
		{"symlink parent base", []string{root}, filepath.Join(root, "symlink-base"), []string{"secret"}, false},
		{"symlink whole base", []string{root}, filepath.Join(root, "src"), []string{"."}, false},
		{"symlink named dir", []string{root}, filepath.Join(root, "src"), []string{"ok.txt", "link"}, false},
		{"symlink nested parent", []string{root}, filepath.Join(root, "src"), []string{"ok.txt", "link/secret"}, false},
		{"symlink nested file", []string{root}, filepath.Join(root, "src"), []string{"ok.txt", "sub/filelink"}, false},
		{"hardlink source", []string{root}, filepath.Join(root, "src"), []string{"ok.txt", "hardlink"}, false},
		{"fifo source", []string{root}, filepath.Join(root, "src"), []string{"ok.txt", "fifo"}, false},
		{"missing member", []string{root}, filepath.Join(root, "src"), []string{"ok.txt", "missing"}, false},
		{"symlink in target", []string{root}, targetLink, nil, true},
		{"fifo in target", []string{root}, targetFifo, nil, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			assertNoLeakedFDs(func() {
				if cmd, err := Command(test.roots, test.base, test.files, test.push, false); err == nil {
					closeExtraFiles(cmd)
					t.Fatalf("Command unexpectedly succeeded")
				}
			})
		})
	}
}

func TestLocalTarBwrapRoundTripAndIsolation(t *testing.T) {
	if os.Getenv("FAREXEC_TEST_BWRAP") != "1" {
		t.Skip("set FAREXEC_TEST_BWRAP=1 to run the bwrap integration tests")
	}

	root := t.TempDir()
	src := filepath.Join(root, "src")
	if err := os.MkdirAll(filepath.Join(src, "a", "deep"), 0700); err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{
		"-C":                         []byte("dash-c"),
		"--overwrite":                []byte("dash-overwrite"),
		"*.csv":                      []byte("literal-glob"),
		"space ' \" \n.txt":          []byte("tricky-name"),
		"a/b":                        []byte("sibling-b"),
		"a/c":                        []byte("sibling-c"),
		"a/deep/payload.bin":         bytes.Repeat([]byte{0x00, 0x7f, 0xff, 0x0a}, 16384),
		"unselected/should-not-copy": []byte("hidden"),
	}
	for rel, data := range files {
		p := filepath.Join(src, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	// 1. Pull named operands (siblings, redundant nested path, tricky literal names) into missing target base.
	dstNamed := filepath.Join(root, "nested", "dst-named")
	archive := runLocalPull(t, root, src, []string{"-C", "--overwrite", "*.csv", "space ' \" \n.txt", "a", "a/b", "a/c"})
	runLocalPush(t, root, dstNamed, archive, false, true)
	for rel, want := range files {
		if strings.HasPrefix(rel, "unselected/") {
			if _, err := os.Stat(filepath.Join(dstNamed, rel)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("unselected file leaked into target: %s (%v)", rel, err)
			}
			continue
		}
		got, err := os.ReadFile(filepath.Join(dstNamed, rel))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("%s mismatch: got %d bytes (%v), want %d bytes", rel, len(got), err, len(want))
		}
	}

	// 2. Pull whole base (".") including unselected subtree.
	dstWhole := filepath.Join(root, "dst-whole")
	wholeArchive := runLocalPull(t, root, src, []string{"."})
	runLocalPush(t, root, dstWhole, wholeArchive, false, true)
	for rel, want := range files {
		got, err := os.ReadFile(filepath.Join(dstWhole, rel))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("whole %s mismatch: %v", rel, err)
		}
	}

	// 3. Overwrite modes, existing 0700 permissions on "." and subdirs, and hardlink write-through protection.
	outside := t.TempDir()
	outsideHardlink := filepath.Join(outside, "shared-outside")
	if err := os.WriteFile(outsideHardlink, []byte("original-outside"), 0600); err != nil {
		t.Fatal(err)
	}
	payloadArchive := buildTestTar(t, []testTarEntry{
		{name: ".", isDir: true, mode: 0755},
		{name: "sub", isDir: true, mode: 0755},
		{name: "sub/hit", data: []byte("replaced")},
		{name: "sub/fresh", data: []byte("fresh")},
	})
	for _, overwrite := range []bool{false, true} {
		dst := t.TempDir()
		if err := os.Chmod(dst, 0700); err != nil {
			t.Fatal(err)
		}
		sub := filepath.Join(dst, "sub")
		if err := os.Mkdir(sub, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(sub, 0700); err != nil {
			t.Fatal(err)
		}
		sibling := filepath.Join(sub, "unrelated")
		if err := os.WriteFile(sibling, []byte("keep"), 0600); err != nil {
			t.Fatal(err)
		}
		hit := filepath.Join(sub, "hit")
		if err := os.Link(outsideHardlink, hit); err != nil {
			t.Fatal(err)
		}
		runLocalPush(t, dst, dst, payloadArchive, overwrite, overwrite)
		for _, d := range []string{dst, sub} {
			info, err := os.Stat(d)
			if err != nil || info.Mode().Perm() != 0700 {
				t.Fatalf("overwrite=%v changed permissions on %s: %v (%v)", overwrite, d, info, err)
			}
		}
		if got, err := os.ReadFile(sibling); err != nil || string(got) != "keep" {
			t.Fatalf("overwrite=%v modified unrelated sibling: %q (%v)", overwrite, got, err)
		}
		if got, err := os.ReadFile(outsideHardlink); err != nil || string(got) != "original-outside" {
			t.Fatalf("overwrite=%v wrote through hardlink outside root: %q (%v)", overwrite, got, err)
		}
		wantHit := "original-outside"
		if overwrite {
			wantHit = "replaced"
		}
		if got, err := os.ReadFile(hit); err != nil || string(got) != wantHit {
			t.Fatalf("overwrite=%v hit = %q (%v), want %q", overwrite, got, err, wantHit)
		}
		if got, err := os.ReadFile(filepath.Join(sub, "fresh")); err != nil || string(got) != "fresh" {
			t.Fatalf("overwrite=%v fresh = %q (%v)", overwrite, got, err)
		}
	}

	// 4. Reject untrusted tar entries (symlink, hardlink, FIFO, .. traversal).
	escapeTarget := filepath.Join(outside, "escaped")
	for _, tc := range []struct {
		name    string
		entries []testTarEntry
		absent  string
	}{
		{"symlink", []testTarEntry{{name: "sym", typeflag: tar.TypeSymlink, linkname: outside}}, ""},
		{"hardlink", []testTarEntry{{name: "a", data: []byte("x")}, {name: "h", typeflag: tar.TypeLink, linkname: "a"}}, "h"},
		{"fifo", []testTarEntry{{name: "pipe", typeflag: tar.TypeFifo}}, "pipe"},
		{"dotdot", []testTarEntry{{name: "../escaped", data: []byte("bad")}}, ""},
	} {
		t.Run("reject-"+tc.name, func(t *testing.T) {
			dst := t.TempDir()
			if err := os.Chmod(dst, 0700); err != nil {
				t.Fatal(err)
			}
			runLocalPush(t, dst, dst, buildTestTar(t, tc.entries), true, false)
			if tc.absent != "" {
				if _, err := os.Lstat(filepath.Join(dst, tc.absent)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("%s unexpectedly created entry %q (%v)", tc.name, tc.absent, err)
				}
			}
			if _, err := os.Lstat(filepath.Join(dst, "sym")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("symlink created: %v", err)
			}
			if _, err := os.Lstat(escapeTarget); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("dotdot archive wrote outside target: %v", err)
			}
		})
	}
}

func runLocalPull(t *testing.T, root, base string, files []string) []byte {
	t.Helper()
	cmd, err := Command([]string{root}, base, files, false, false)
	if err != nil {
		t.Fatal(err)
	}
	var out, errBuf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errBuf
	err = cmd.Start()
	closeExtraFiles(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("localtar pull failed: %v (%s)", err, errBuf.String())
	}
	return out.Bytes()
}

func runLocalPush(t *testing.T, root, base string, archive []byte, overwrite, wantOK bool) {
	t.Helper()
	cmd, err := Command([]string{root}, base, nil, true, overwrite)
	if err != nil {
		t.Fatal(err)
	}
	var errBuf bytes.Buffer
	cmd.Stdin = bytes.NewReader(archive)
	cmd.Stderr = &errBuf
	err = cmd.Start()
	closeExtraFiles(cmd)
	if err != nil {
		t.Fatal(err)
	}
	err = cmd.Wait()
	if wantOK && err != nil {
		t.Fatalf("localtar push failed: %v (%s)", err, errBuf.String())
	}
	if !wantOK && err == nil {
		t.Fatalf("localtar push unexpectedly succeeded")
	}
}

type testTarEntry struct {
	name     string
	isDir    bool
	typeflag byte
	linkname string
	mode     int64
	data     []byte
}

func buildTestTar(t *testing.T, entries []testTarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		mode := e.mode
		if mode == 0 {
			mode = 0644
			if e.isDir {
				mode = 0755
			}
		}
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
			if e.isDir {
				tf = tar.TypeDir
			}
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: tf,
			Linkname: e.linkname,
			Mode:     mode,
			Size:     int64(len(e.data)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if len(e.data) > 0 {
			if _, err := io.Copy(tw, bytes.NewReader(e.data)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func closeExtraFiles(cmd *exec.Cmd) {
	if cmd == nil {
		return
	}
	for _, f := range cmd.ExtraFiles {
		if f != nil {
			_ = f.Close()
		}
	}
	cmd.ExtraFiles = nil
}

func openFDCount(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatal(err)
	}
	return len(entries)
}
