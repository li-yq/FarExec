package instance

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestFileCommandLockAndMounts(t *testing.T) {
	const name = "sample"
	s, _, config := testStore(t, "/project/data")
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
	check := func(write bool, bind string) func() {
		t.Helper()
		cmd, release, err := s.FileCommand(name, write)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(release)
		want := []string{bind, "3", s.workdir, "--as-pid-1", "--ro-bind-fd", "4", fileHelperPath,
			"--chdir", s.workdir, "--", fileHelperPath, "fs-helper"}
		if len(cmd.ExtraFiles) != 2 || len(cmd.Args) < len(want) || !slices.Equal(cmd.Args[len(cmd.Args)-len(want):], want) {
			t.Fatalf("unexpected file command: %v (fds: %d)", cmd.Args, len(cmd.ExtraFiles))
		}
		return release
	}
	release := check(true, "--bind-fd")
	check(false, "--ro-bind-fd")()
	child := exec.CommandContext(t.Context(), binary, "-test.run=^TestFileCommandLockProcess$", "-test.timeout=10s")
	child.Env = append(os.Environ(), "FAREXEC_TEST_FILE_LOCK_CONFIG="+config)
	if out, err := child.CombinedOutput(); err != nil {
		t.Fatalf("writer lock in second process: %q (%v)", out, err)
	}
	if _, err := s.Handle("instance.archive", []byte(`{"instance":"sample"}`)); !errors.Is(err, errBusy) {
		t.Fatalf("archive during write: %v", err)
	}
	release()
	check(true, "--bind-fd")()
	handle(t, s, "instance.archive", `{"instance":"sample"}`)
	check(false, "--ro-bind-fd")()
	if _, _, err := s.FileCommand(name, true); !errors.Is(err, errArchived) {
		t.Fatalf("archived write: %v", err)
	}
}

func TestFileCommandLockProcess(t *testing.T) {
	config := os.Getenv("FAREXEC_TEST_FILE_LOCK_CONFIG")
	if config == "" {
		t.Skip("file lock subprocess helper")
	}
	s, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, release, err := s.FileCommand("sample", true); !errors.Is(err, ErrFileBusy) {
		if release != nil {
			release()
		}
		t.Fatalf("expected writer contention across processes, got %v", err)
	}
}

func TestBwrapCommand(t *testing.T) {
	if os.Getenv("FAREXEC_TEST_BWRAP") != "1" {
		t.Skip("set FAREXEC_TEST_BWRAP=1 to run bubblewrap")
	}
	s, root, config := testStore(t, "/project/data")
	handle(t, s, "instance.create", `{"name":"sample"}`)
	workspace := filepath.Join(root, "sample", workspaceName)
	if err := os.Mkdir(filepath.Join(workspace, "sub dir"), 0700); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(t.TempDir(), "host-secret")
	if err := os.WriteFile(secret, []byte("host secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(workspace, "outside")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAREXEC_TEST_SECRET", "host only")
	cmd, release, err := s.Command("sample", "", []string{"/bin/bash", "-ec", `
[[ $PWD == /project/data && $HOME == /tmp && -z ${FAREXEC_TEST_SECRET+x} ]]
[[ ! -e "$1" && ! -e outside && ! -e /proc/self/fd/3 ]]
grep -q ' /usr ro[, ]' /proc/self/mountinfo
read -r line
printf '%s\n' "$line" > 'sub dir/persisted'
printf 'temporary\n' > /tmp/farexec-private
printf '<%s>\n' "$2" "$3" "$4"
printf 'stderr\n' >&2
exit 23
`, "test", secret, "", "hello 'world'", "line\nbreak"})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	cmd.Stdin = strings.NewReader("workspace contents\n")
	out, err := cmd.CombinedOutput()
	release()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 23 || string(out) != "<>\n<hello 'world'>\n<line\nbreak>\nstderr\n" {
		t.Fatalf("unexpected sandbox exit: %q (%v)", out, err)
	}
	if data, err := os.ReadFile(filepath.Join(workspace, "sub dir", "persisted")); err != nil || string(data) != "workspace contents\n" {
		t.Fatalf("persistence: %q (%v)", data, err)
	}
	s, err = Open(config)
	if err != nil {
		t.Fatal(err)
	}
	cmd, release, err = s.Command("sample", "/project/data/sub dir", []string{"/bin/bash", "-ec", `
[[ ! -e /tmp/farexec-private ]]
printf '%s\n' "$PWD"
cat persisted
`})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	out, err = cmd.CombinedOutput()
	if err != nil || string(out) != "/project/data/sub dir\nworkspace contents\n" {
		t.Fatalf("unexpected second sandbox exit: %q (%v)", out, err)
	}
}
