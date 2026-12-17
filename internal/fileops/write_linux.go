package fileops

import (
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

type writeResult struct {
	Version string `json:"version"`
}

type editResult struct {
	Version       string `json:"version"`
	Diff          string `json:"diff"`
	DryRun        bool   `json:"dry_run"`
	DiffTruncated bool   `json:"diff_truncated,omitempty"`
}

var (
	errVersion = errors.New("file version conflict")
	errMissing = errors.New("target file does not exist")
	errChanged = errors.New("target file changed during the operation")
)

func change(method string, p params) (any, error) {
	write := method == "fs.write"
	var edits []replacement
	if write {
		if p.content == nil {
			return nil, errors.New("content is required")
		}
		if err := validateText(*p.content); err != nil {
			return nil, err
		}
	} else {
		var err error
		edits, err = decodeEdits(p.edits)
		if err != nil {
			return nil, err
		}
	}

	create := write && p.expected == nil
	parent, name, err := openParent(p.path, create)
	if err != nil {
		if errors.Is(err, errMissing) && p.expected != nil {
			return nil, errVersion
		}
		return nil, err
	}
	defer parent.Close()
	dir := int(parent.Fd())
	initial, err := inspectTarget(dir, name)
	if err != nil {
		return nil, err
	}
	var original string
	if initial != nil {
		original, err = readTarget(dir, name, initial)
		if err != nil {
			return nil, err
		}
	} else if p.expected != nil {
		return nil, errVersion
	} else if !create {
		return nil, errMissing
	}
	if p.expected != nil && *p.expected != version(original) {
		return nil, errVersion
	}

	if write {
		if err := replaceFile(dir, name, *p.content, initial); err != nil {
			return nil, err
		}
		return writeResult{Version: version(*p.content)}, nil
	}
	projected, diff, truncated, err := applyEdits(original, edits)
	if err != nil {
		return nil, err
	}
	if !p.dryRun && projected != original {
		if err := replaceFile(dir, name, projected, initial); err != nil {
			return nil, err
		}
	}
	return editResult{Version: version(projected), Diff: diff, DryRun: p.dryRun, DiffTruncated: truncated}, nil
}

func openParent(path string, create bool) (*os.File, string, error) {
	cwd, err := os.Getwd()
	if err != nil {
		return nil, "", errors.New("cannot locate the persistent workdir")
	}
	rel, err := filepath.Rel(cwd, path)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, "../") || strings.HasSuffix(path, "/") {
		return nil, "", errors.New("write path must name a file under the persistent workdir")
	}
	root, err := os.OpenRoot(".")
	if err != nil {
		return nil, "", errors.New("cannot open the persistent workdir")
	}
	defer root.Close()
	parent, name := filepath.Dir(rel), filepath.Base(rel)
	const flags = os.O_RDONLY | unix.O_DIRECTORY | unix.O_NONBLOCK
	dir, err := root.OpenFile(parent, flags, 0)
	if errors.Is(err, os.ErrNotExist) {
		if !create {
			return nil, "", errMissing
		}
		if err := root.MkdirAll(parent, 0777); err != nil {
			return nil, "", errors.New("cannot create target parent in the persistent workdir")
		}
		dir, err = root.OpenFile(parent, flags, 0)
	}
	if err != nil {
		return nil, "", errors.New("cannot access target parent within the persistent workdir")
	}
	return dir, name, nil
}

func inspectTarget(dir int, name string) (*unix.Stat_t, error) {
	var info unix.Stat_t
	switch err := unix.Fstatat(dir, name, &info, unix.AT_SYMLINK_NOFOLLOW); {
	case errors.Is(err, os.ErrNotExist):
		return nil, nil
	case err != nil:
		return nil, errors.New("cannot inspect target file")
	case info.Mode&unix.S_IFMT != unix.S_IFREG:
		return nil, errors.New("target must be a regular file and cannot be a symlink")
	default:
		return &info, nil
	}
}

func readTarget(dir int, name string, initial *unix.Stat_t) (string, error) {
	fd, err := unix.Openat(dir, name, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_NOCTTY, 0)
	if err != nil {
		return "", errors.New("cannot open target file")
	}
	file := os.NewFile(uintptr(fd), name)
	defer file.Close()
	var info unix.Stat_t
	if unix.Fstat(fd, &info) != nil || !sameTarget(initial, &info) {
		return "", errChanged
	}
	text, err := readText(file)
	if err != nil {
		return "", err
	}
	if unix.Fstat(fd, &info) != nil || !sameTarget(initial, &info) {
		return "", errChanged
	}
	return text, nil
}

func sameTarget(a, b *unix.Stat_t) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Dev == b.Dev && a.Ino == b.Ino && a.Mode == b.Mode && a.Size == b.Size && a.Mtim == b.Mtim && a.Ctim == b.Ctim
}

func replaceFile(dir int, name, text string, initial *unix.Stat_t) error {
	// All basenames here are relative to the directory pinned by os.Root.
	temp := ".farexec-" + rand.Text()
	fd, err := unix.Openat(dir, temp, unix.O_WRONLY|unix.O_CLOEXEC|unix.O_CREAT|unix.O_EXCL, 0600)
	if err != nil {
		return errors.New("cannot create temporary file")
	}
	defer unix.Unlinkat(dir, temp, 0)
	file := os.NewFile(uintptr(fd), temp)
	_, err = file.WriteString(text)
	if err == nil && initial != nil {
		err = unix.Fchmod(fd, uint32(initial.Mode)&07777)
	}
	closeErr := file.Close()
	if err != nil || closeErr != nil {
		return errors.New("cannot prepare replacement file")
	}
	current, err := inspectTarget(dir, name)
	if err != nil {
		return err
	}
	if !sameTarget(initial, current) {
		return errChanged
	}
	if initial == nil {
		// Publish a new file without replacing a target created in the meantime.
		err = unix.Linkat(dir, temp, dir, name, 0)
	} else {
		err = unix.Renameat(dir, temp, dir, name)
	}
	if err != nil {
		return errors.New("cannot publish replacement file")
	}
	return nil
}
