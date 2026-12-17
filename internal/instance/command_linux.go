package instance

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

// Command prepares the sandbox. The caller must release it after waiting for
// the command, or immediately if it decides not to start it or startup fails.
func (s *Store) Command(name, workdir string, argv []string) (*exec.Cmd, func(), error) {
	if workdir == "" {
		workdir = s.workdir
	}
	if !absolutePath(workdir) {
		return nil, nil, errors.New("workdir must be an absolute sandbox path")
	}
	if len(argv) == 0 || argv[0] == "" {
		return nil, nil, errors.New("program is required")
	}
	for _, arg := range argv {
		if strings.ContainsRune(arg, '\x00') {
			return nil, nil, errors.New("program arguments cannot contain NUL")
		}
	}
	dir, err := s.openInstance(name)
	if err != nil {
		return nil, nil, err
	}
	defer dir.Close()
	active, err := lock(dir, activityLock, 0, unix.LOCK_SH)
	if err != nil {
		return nil, nil, err
	}
	var workspace *os.File
	release := sync.OnceFunc(func() {
		if workspace != nil {
			_ = workspace.Close()
		}
		_ = active.Close()
	})
	ready := false
	defer func() {
		if !ready {
			release()
		}
	}()
	m, err := readMetadata(dir)
	if err != nil {
		return nil, nil, err
	}
	if m.Archived {
		return nil, nil, errArchived
	}
	workspace, err = openAt(dir, workspaceName, unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return nil, nil, errors.New("cannot open instance workspace")
	}

	args := []string{
		"--unshare-all", "--die-with-parent", "--new-session", "--clearenv",
		"--hostname", "farexec",
		"--setenv", "PATH", "/usr/bin:/bin",
		"--setenv", "HOME", "/tmp",
		"--setenv", "LANG", "C.UTF-8",
		"--ro-bind", "/usr", "/usr",
		"--ro-bind", "/bin", "/bin",
		"--ro-bind-try", "/lib", "/lib",
		"--ro-bind-try", "/lib64", "/lib64",
		"--tmpfs", "/tmp", "--proc", "/proc", "--dev", "/dev",
		"--bind-fd", "3", s.workdir,
		"--chdir", workdir, "--",
	}
	cmd := exec.Command("bwrap", append(args, argv...)...)
	if cmd.Err != nil {
		return nil, nil, errors.New("bwrap is unavailable")
	}
	cmd.Env = []string{}
	cmd.ExtraFiles = []*os.File{workspace}
	ready = true
	return cmd, release, nil
}
