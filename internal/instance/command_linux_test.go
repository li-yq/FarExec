package instance

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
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
		want := []string{
			"bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv",
			"--hostname", "farexec", "--setenv", "PATH", "/usr/bin:/bin",
			"--setenv", "HOME", "/tmp", "--setenv", "LANG", "C.UTF-8",
			"--ro-bind", "/usr", "/usr", "--ro-bind", "/bin", "/bin",
			"--ro-bind-try", "/lib", "/lib", "--ro-bind-try", "/lib64", "/lib64",
			"--tmpfs", "/tmp", "--proc", "/proc", "--dev", "/dev",
			bind, "3", s.workdir, "--as-pid-1", "--ro-bind-fd", "4", fileHelperPath,
			"--chdir", s.workdir, "--", fileHelperPath, "fs-helper"}
		if len(cmd.ExtraFiles) != 2 || !slices.Equal(cmd.Args, want) || cmd.Env == nil || len(cmd.Env) != 0 {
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

func TestCustomIsolationCommand(t *testing.T) {
	const name = "sample"
	base := testConfig(t, filepath.Join(t.TempDir(), "instances"), "/workspace")
	base = strings.Replace(base, `type = "bwrap"`, `type = "bwrap"`+"\n"+exampleIsolation, 1)
	s, err := Open(writeConfig(t, base))
	if err != nil {
		t.Fatal(err)
	}
	handle(t, s, "instance.create", `{"name":"sample"}`)
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "bwrap"), []byte("#!/bin/sh\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)
	prefix := []string{
		"bwrap", "--unshare-all", "--die-with-parent", "--new-session",
		"--ro-bind", "/data/rootfs", "/",
		"--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp",
		"--clearenv", "--setenv", "HOME", "/workspace",
		"--setenv", "PATH", "/usr/bin:/bin",
	}
	for _, tc := range []struct {
		name    string
		command func() (*exec.Cmd, func(), error)
		suffix  []string
		fds     int
	}{
		{"command", func() (*exec.Cmd, func(), error) { return s.Command(name, "", []string{"printf", "hello world", ""}) },
			[]string{"--bind-fd", "3", "/workspace", "--chdir", "/workspace", "--", "printf", "hello world", ""}, 1},
		{"file read", func() (*exec.Cmd, func(), error) { return s.FileCommand(name, false) },
			[]string{"--ro-bind-fd", "3", "/workspace", "--as-pid-1", "--ro-bind-fd", "4", fileHelperPath,
				"--chdir", "/workspace", "--", fileHelperPath, "fs-helper"}, 2},
		{"pull", func() (*exec.Cmd, func(), error) { return s.PullCommand(name, "/workspace", []string{"a b"}) },
			[]string{"--ro-bind-fd", "3", "/workspace", "--chdir", "/workspace", "--", "tar", "-cf", "-", "--", "a b"}, 1},
		{"push", func() (*exec.Cmd, func(), error) { return s.PushCommand(name, "/workspace", false) },
			[]string{"--bind-fd", "3", "/workspace", "--as-pid-1", "--ro-bind-fd", "4", fileHelperPath,
				"--chdir", "/workspace", "--", fileHelperPath, "tar-helper", "."}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd, release, err := tc.command()
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			want := append(slices.Clone(prefix), tc.suffix...)
			if !slices.Equal(cmd.Args, want) || len(cmd.ExtraFiles) != tc.fds || cmd.Env != nil {
				t.Fatalf("unexpected sandbox command %q, fds %d, env %q", cmd.Args, len(cmd.ExtraFiles), cmd.Env)
			}
		})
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

func TestBwrapSharedWorkspaces(t *testing.T) {
	if os.Getenv("FAREXEC_TEST_BWRAP") != "1" {
		t.Skip("set FAREXEC_TEST_BWRAP=1 to run bubblewrap")
	}
	base := t.TempDir()
	root, workspaces := filepath.Join(base, "instances"), filepath.Join(base, "workspaces")
	cfg := strings.Replace(testConfig(t, root, "/workspace"), "[isolation]",
		"workspace_storage = "+strconv.Quote(workspaces)+"\nshare_workspaces = true\n[isolation]", 1)
	s, err := Open(writeConfig(t, cfg))
	if err != nil {
		t.Fatal(err)
	}
	handle(t, s, "instance.create", `{"name":"prep"}`)
	handle(t, s, "instance.create", `{"name":"run"}`)
	source := filepath.Join(workspaces, "prep", "input")
	if err := os.WriteFile(source, []byte("input"), 0600); err != nil {
		t.Fatal(err)
	}
	handle(t, s, "instance.archive", `{"instance":"prep"}`)

	check := func(store *Store, script string) {
		t.Helper()
		cmd, release, err := store.Command("run", "", []string{"/bin/sh", "-ec", script})
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("sandbox: %s (%v)", out, err)
		}
	}
	check(s, `
test "$(cat /workspaces/prep/input)" = input
test ! -e /workspaces/prep/metadata.json
! (printf changed > /workspaces/prep/input) 2>/dev/null || exit 1
! rm /workspaces/prep/input 2>/dev/null || exit 1
! mkdir /workspaces/prep/other 2>/dev/null || exit 1
! (printf changed > /workspaces/run/readonly) 2>/dev/null || exit 1
printf output > /workspace/result
test "$(cat /workspaces/run/result)" = output
`)
	if data, err := os.ReadFile(filepath.Join(workspaces, "run", "result")); err != nil || string(data) != "output" {
		t.Fatalf("shared sandbox wrote %q, %v", data, err)
	}
	if data, err := os.ReadFile(source); err != nil || string(data) != "input" {
		t.Fatalf("shared sandbox changed the source to %q, %v", data, err)
	}
	unshared, err := Open(writeConfig(t, strings.Replace(cfg, "share_workspaces = true", "share_workspaces = false", 1)))
	if err != nil {
		t.Fatal(err)
	}
	check(unshared, `test ! -e /workspaces && test "$(cat /workspace/result)" = output`)

	pull, release, err := s.PullCommand("prep", "/workspace", []string{"input"})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if slices.Contains(pull.Args, sharedWorkspacesMount) || len(pull.ExtraFiles) != 1 {
		t.Fatalf("transfer unexpectedly has the shared mount: %q", pull.Args)
	}
	if out, err := pull.Output(); err != nil || len(out) == 0 {
		t.Fatalf("cannot pull the archived split workspace: %v", err)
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
