package instance

import (
	"archive/tar"
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
)

func TestTransferCommand(t *testing.T) {
	s, _, _ := testStore(t, "/project/data")
	handle(t, s, "instance.create", `{"name":"sample"}`)
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	binDir := t.TempDir()
	if err := os.Symlink(binary, filepath.Join(binDir, "bwrap")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)

	for _, base := range []string{"", "relative", "/tmp/target", "/project/database", "/project/data/link/../target", "/project/data/\x00"} {
		if cmd, release, err := s.PushCommand("sample", base, false); err == nil {
			release()
			t.Errorf("accepted invalid push base %q: %v", base, cmd.Args)
		}
	}
	push, release, err := s.PushCommand("sample", "/project//data/sub dir", true)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	wantPush := []string{"--bind-fd", "3", s.workdir, "--as-pid-1", "--ro-bind-fd", "4", fileHelperPath,
		"--chdir", s.workdir, "--", fileHelperPath, "tar-helper", "sub dir", "--overwrite"}
	if !slices.Equal(push.Args[len(push.Args)-len(wantPush):], wantPush) {
		t.Fatalf("unexpected push arguments: %v", push.Args)
	}
	if push.SysProcAttr.Pdeathsig != syscall.SIGKILL || !slices.Contains(push.Args, "--die-with-parent") {
		t.Fatalf("push is missing parent death cleanup: %+v", push)
	}
	_, doneWrite, err := s.FileCommand("sample", true)
	if err != nil {
		t.Fatalf("file writer during push: %v", err)
	}
	defer doneWrite()
	_, donePush, err := s.PushCommand("sample", s.workdir, false)
	if err != nil {
		t.Fatalf("another push during file write: %v", err)
	}
	donePush()
	doneWrite()
	if _, err := s.Handle("instance.archive", []byte(`{"instance":"sample"}`)); !errors.Is(err, errBusy) {
		t.Fatalf("archive during push: %v", err)
	}
	release()
	handle(t, s, "instance.archive", `{"instance":"sample"}`)
	if _, done, err := s.PushCommand("sample", s.workdir, false); !errors.Is(err, errArchived) {
		if done != nil {
			done()
		}
		t.Fatalf("archived push: %v", err)
	}
	pull, done, err := s.PullCommand("sample", "/project/data/sub dir", []string{"-C", "a ' b", "*", "."})
	if err != nil {
		t.Fatal(err)
	}
	defer done()
	wantPull := []string{"--ro-bind-fd", "3", s.workdir, "--chdir", "/project/data/sub dir",
		"--", "tar", "-cf", "-", "--", "./-C", "a ' b", "*", "."}
	if !slices.Equal(pull.Args[len(pull.Args)-len(wantPull):], wantPull) {
		t.Fatalf("unexpected pull arguments: %v", pull.Args)
	}
	if pull.SysProcAttr.Pdeathsig != syscall.SIGKILL || !slices.Contains(pull.Args, "--die-with-parent") {
		t.Fatalf("pull is missing parent death cleanup: %+v", pull)
	}
}

func TestPushTarOverwriteModes(t *testing.T) {
	version, err := exec.Command("tar", "--version").Output()
	if err != nil || !bytes.Contains(version, []byte("GNU tar")) {
		t.Skip("GNU tar is required")
	}
	var archive bytes.Buffer
	writer := tar.NewWriter(&archive)
	for _, name := range []string{".", "./dir"} {
		if err := writer.WriteHeader(&tar.Header{Name: name, Typeflag: tar.TypeDir, Mode: 0755}); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"./dir/new", "./dir/collision"} {
		if err := writer.WriteHeader(&tar.Header{Name: name, Mode: 0644, Size: 3}); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write([]byte("new")); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		name      string
		overwrite bool
		want      string
	}{
		{"keep", false, "old"},
		{"replace", true, "new"},
	} {
		t.Run(test.name, func(t *testing.T) {
			base := t.TempDir()
			if err := os.Chmod(base, 0700); err != nil {
				t.Fatal(err)
			}
			dir := filepath.Join(base, "dir")
			if err := os.Mkdir(dir, 0700); err != nil {
				t.Fatal(err)
			}
			sibling := filepath.Join(dir, "untouched")
			if err := os.WriteFile(sibling, []byte("old"), 0600); err != nil {
				t.Fatal(err)
			}
			collision := filepath.Join(dir, "collision")
			if err := os.Link(sibling, collision); err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), "tar", pushTarArgs(test.overwrite)[1:]...)
			cmd.Dir, cmd.Stdin = base, bytes.NewReader(archive.Bytes())
			out, err := cmd.CombinedOutput()
			if (err == nil) != test.overwrite || (!test.overwrite && !strings.Contains(string(out), "collision")) {
				t.Fatalf("unexpected tar result: %s (%v)", out, err)
			}
			for _, path := range []string{base, dir} {
				info, err := os.Stat(path)
				if err != nil || info.Mode().Perm() != 0700 {
					t.Fatalf("changed directory permissions on %s: %v (%v)", path, info, err)
				}
			}
			for path, want := range map[string]string{sibling: "old", collision: test.want, filepath.Join(dir, "new"): "new"} {
				if got, err := os.ReadFile(path); err != nil || string(got) != want {
					t.Errorf("%s = %q (%v), want %q", path, got, err, want)
				}
			}
		})
	}
}
