package instance

import (
	"errors"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

const fileHelperPath = "/tmp/.farexec-fs-helper"

var defaultIsolationCommand = []string{
	"bwrap", "--unshare-all", "--die-with-parent", "--new-session", "--clearenv",
	"--hostname", "farexec",
	"--setenv", "PATH", "/usr/bin:/bin",
	"--setenv", "HOME", "/tmp",
	"--setenv", "LANG", "C.UTF-8",
	"--ro-bind", "/usr", "/usr",
	"--ro-bind", "/bin", "/bin",
	"--ro-bind-try", "/lib", "/lib",
	"--ro-bind-try", "/lib64", "/lib64",
	"--tmpfs", "/tmp", "--proc", "/proc", "--dev", "/dev",
}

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
	return s.command(name, workdir, argv, false, true)
}

// FileCommand prepares the sandboxed helper. A busy writer may be retried
// until the caller's deadline. The caller releases the locks after waiting.
func (s *Store) FileCommand(name string, write bool) (*exec.Cmd, func(), error) {
	return s.command(name, s.workdir, []string{fileHelperPath, "fs-helper"}, true, write)
}

// IsFileHelper checks that the helper is the sandbox's PID 1 and is mounted read-only.
func IsFileHelper() bool {
	if os.Getpid() != 1 {
		return false
	}
	exe, err := os.Executable()
	if err != nil || exe != fileHelperPath {
		return false
	}
	var fs unix.Statfs_t
	return unix.Statfs("/proc/self/exe", &fs) == nil && fs.Flags&unix.ST_RDONLY != 0
}

func (s *Store) command(name, workdir string, argv []string, helper, write bool) (*exec.Cmd, func(), error) {
	dir, err := s.openInstance(name)
	if err != nil {
		return nil, nil, err
	}
	defer dir.Close()
	var files []*os.File
	release := sync.OnceFunc(func() {
		for _, file := range files {
			_ = file.Close()
		}
	})
	ready := false
	defer func() {
		if !ready {
			release()
		}
	}()
	if write {
		mode := unix.LOCK_SH
		if helper {
			mode |= unix.LOCK_NB
		}
		active, err := lock(dir, activityLock, 0, mode)
		if helper && errors.Is(err, errBusy) {
			return nil, nil, ErrFileBusy
		}
		if err != nil {
			return nil, nil, err
		}
		files = append(files, active)
	}
	m, err := readMetadata(dir)
	if err != nil {
		return nil, nil, err
	}
	if write && m.Archived {
		return nil, nil, errArchived
	}
	if helper && write {
		guard, err := lock(dir, fileWriteLock, unix.O_CREAT, unix.LOCK_EX|unix.LOCK_NB)
		if errors.Is(err, errBusy) {
			return nil, nil, ErrFileBusy
		}
		if err != nil {
			return nil, nil, err
		}
		files = append(files, guard)
	}
	workspace, err := openAt(dir, workspaceName, unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return nil, nil, errors.New("cannot open instance workspace")
	}
	files = append(files, workspace)
	extraFiles := []*os.File{workspace}

	prefix := s.isolationCommand
	if prefix == nil {
		prefix = defaultIsolationCommand
	}
	args := slices.Clone(prefix[1:])
	bind := "--ro-bind-fd"
	if write {
		bind = "--bind-fd"
	}
	args = append(args, bind, "3", s.workdir)
	if helper {
		fd, err := unix.Open("/proc/self/exe", unix.O_PATH|unix.O_CLOEXEC, 0)
		if err != nil {
			return nil, nil, errors.New("cannot open file helper executable")
		}
		exe := os.NewFile(uintptr(fd), "file helper executable")
		files = append(files, exe)
		extraFiles = append(extraFiles, exe)
		args = append(args, "--as-pid-1", "--ro-bind-fd", "4", fileHelperPath)
	}
	args = append(args, "--chdir", workdir, "--")
	cmd := exec.Command(prefix[0], append(args, argv...)...)
	if cmd.Err != nil {
		return nil, nil, errors.New("bwrap is unavailable")
	}
	if s.isolationCommand == nil {
		cmd.Env = []string{}
	}
	cmd.ExtraFiles = extraFiles
	ready = true
	return cmd, release, nil
}
