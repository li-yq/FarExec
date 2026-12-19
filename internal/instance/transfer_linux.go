package instance

import (
	"errors"
	"os"
	"os/exec"
	"path"
	"strings"
	"syscall"

	"farexec/internal/transfer"
	"golang.org/x/sys/unix"
)

// PullCommand prepares a read-only tar stream. The caller releases it after use.
func (s *Store) PullCommand(name, base string, files []string) (*exec.Cmd, func(), error) {
	if !absolutePath(base) {
		return nil, nil, errors.New("source base must be an absolute sandbox directory")
	}
	if err := transfer.ValidateFiles(files); err != nil {
		return nil, nil, err
	}
	argv := []string{"tar", "-cf", "-", "--"}
	for _, file := range files {
		if strings.HasPrefix(file, "-") {
			file = "./" + file
		}
		argv = append(argv, file)
	}
	return s.transferCommand(name, base, argv, false)
}

// PushCommand prepares extraction under the workspace and holds the file writer
// and activity locks. The caller releases them after use.
func (s *Store) PushCommand(name, base string, overwrite bool) (*exec.Cmd, func(), error) {
	if !absolutePath(base) {
		return nil, nil, errors.New("target base must be an absolute sandbox directory")
	}
	if hasParentSegment(base) {
		return nil, nil, errors.New("target base cannot contain a '..' path segment")
	}
	base = path.Clean(base)
	relative := "."
	if base != s.workdir {
		var inside bool
		relative, inside = strings.CutPrefix(base, s.workdir+"/")
		if !inside {
			return nil, nil, errors.New("target base must be inside the instance workspace")
		}
	}
	argv := []string{fileHelperPath, "tar-helper", relative}
	if overwrite {
		argv = append(argv, "--overwrite")
	}
	return s.transferCommand(name, s.workdir, argv, true)
}

func hasParentSegment(name string) bool {
	for part := range strings.SplitSeq(name, "/") {
		if part == ".." {
			return true
		}
	}
	return false
}

func (s *Store) transferCommand(name, workdir string, argv []string, push bool) (*exec.Cmd, func(), error) {
	cmd, release, err := s.command(name, workdir, argv, sandboxOptions{helper: push, write: push})
	if err != nil {
		return nil, nil, err
	}
	// Cover parent death during startup, before bwrap applies --die-with-parent.
	cmd.SysProcAttr = &syscall.SysProcAttr{Pdeathsig: syscall.SIGKILL}
	return cmd, release, nil
}

// RunTarHelper opens or creates the extraction base relative to bwrap's
// workspace and replaces the helper with GNU tar.
func RunTarHelper(base string, overwrite bool) error {
	if !IsFileHelper() {
		return errors.New("tar helper requires its sandbox mount")
	}
	if err := transfer.ValidateFiles([]string{base}); err != nil {
		return err
	}
	if err := enterTarBase(base); err != nil {
		return err
	}
	tar, err := exec.LookPath("tar")
	if err != nil {
		return errors.New("tar is unavailable in the sandbox")
	}
	return unix.Exec(tar, pushTarArgs(overwrite), os.Environ())
}

func pushTarArgs(overwrite bool) []string {
	option := "--keep-old-files"
	if overwrite {
		// GNU tar's ordinary replacement unlinks existing file entries before
		// recreating them. Explicit --overwrite can write through hard links.
		option = "--no-overwrite-dir"
	}
	return []string{"tar", "-xf", "-", "--no-same-owner", option}
}

func enterTarBase(base string) error {
	const flags = unix.O_PATH | unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	dir, err := unix.Open(".", flags, 0)
	if err != nil {
		return errors.New("cannot open target workspace")
	}
	for part := range strings.SplitSeq(base, "/") {
		if part == "" || part == "." {
			continue
		}
		next, err := unix.Openat(dir, part, flags, 0)
		if errors.Is(err, unix.ENOENT) {
			if err = unix.Mkdirat(dir, part, 0777); err == nil || errors.Is(err, unix.EEXIST) {
				next, err = unix.Openat(dir, part, flags, 0)
			}
		}
		_ = unix.Close(dir)
		if err != nil {
			return errors.New("cannot open or create target base without following symlinks")
		}
		dir = next
	}
	defer unix.Close(dir)
	if err := unix.Fchdir(dir); err != nil {
		return errors.New("cannot enter target base")
	}
	return nil
}
