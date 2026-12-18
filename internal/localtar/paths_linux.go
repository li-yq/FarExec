package localtar

import (
	"errors"
	"io"
	"os"
	"path"
	"slices"
	"strings"

	"golang.org/x/sys/unix"
)

func allowedBase(roots []string, base string) (string, string, error) {
	if len(roots) == 0 {
		return "", "", errors.New("local transfer is disabled")
	}
	if !path.IsAbs(base) || !validPath(base) {
		return "", "", errors.New("local transfer base must be an absolute path without parent traversal")
	}
	base = path.Clean(base)
	var best string
	for _, root := range roots {
		if !path.IsAbs(root) || !validPath(root) {
			return "", "", errors.New("invalid configured local transfer root")
		}
		root = path.Clean(root)
		if len(root) > len(best) && (base == root || strings.HasPrefix(base, strings.TrimSuffix(root, "/")+"/")) {
			best = root
		}
	}
	if best == "" {
		return "", "", errors.New("local transfer base is outside the configured roots")
	}
	if base == best {
		return best, ".", nil
	}
	return best, strings.TrimPrefix(base[len(best):], "/"), nil
}

func validPath(name string) bool {
	if strings.IndexByte(name, 0) >= 0 {
		return false
	}
	for part := range strings.SplitSeq(name, "/") {
		if part == ".." {
			return false
		}
	}
	return true
}

func memberPaths(files []string) ([]string, error) {
	if len(files) == 0 {
		return nil, errors.New("local transfer requires at least one file")
	}
	names := make([]string, 0, len(files))
	for _, name := range files {
		if name == "" || path.IsAbs(name) || !validPath(name) {
			return nil, errors.New("local transfer members must be relative paths without parent traversal")
		}
		names = append(names, path.Clean(name))
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

func openBase(root, relative string, create bool) (*os.File, error) {
	const dirFlags = unix.O_PATH | unix.O_CLOEXEC | unix.O_DIRECTORY
	fd, err := unix.Openat2(unix.AT_FDCWD, root, &unix.OpenHow{
		Flags: dirFlags, Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if err != nil {
		return nil, errors.New("cannot open configured local transfer root without following links")
	}
	dir := os.NewFile(uintptr(fd), "local transfer root")
	for name := range strings.SplitSeq(relative, "/") {
		if name == "." {
			continue
		}
		next, err := openRelative(dir, name, unix.O_DIRECTORY)
		if create && errors.Is(err, unix.ENOENT) {
			if err = unix.Mkdirat(int(dir.Fd()), name, 0700); err == nil || errors.Is(err, unix.EEXIST) {
				next, err = openRelative(dir, name, unix.O_DIRECTORY)
			}
		}
		dir.Close()
		if err != nil {
			return nil, errors.New("cannot open or create local transfer base without following links or mounts")
		}
		dir = next
	}
	return dir, nil
}

func openRelative(dir *os.File, name string, flags uint64) (*os.File, error) {
	fd, err := unix.Openat2(int(dir.Fd()), name, &unix.OpenHow{
		Flags:   unix.O_PATH | unix.O_NOFOLLOW | unix.O_CLOEXEC | flags,
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "local transfer entry"), nil
}

func checkTree(file *os.File, source bool) error {
	var stat unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &stat); err != nil {
		return errors.New("cannot inspect local transfer entry")
	}
	switch stat.Mode & unix.S_IFMT {
	case unix.S_IFREG:
		if source && stat.Nlink > 1 {
			return errors.New("local transfer source contains a hardlinked file")
		}
		return nil
	case unix.S_IFDIR:
		return checkDirectory(file, source)
	default:
		return errors.New("local transfer supports only regular files and directories")
	}
}

func checkDirectory(dir *os.File, source bool) error {
	fd, err := unix.Openat(int(dir.Fd()), ".", unix.O_RDONLY|unix.O_CLOEXEC|unix.O_DIRECTORY, 0)
	if err != nil {
		return errors.New("cannot read local transfer directory")
	}
	reader := os.NewFile(uintptr(fd), "local transfer directory")
	defer reader.Close()
	for {
		names, err := reader.Readdirnames(128)
		for _, name := range names {
			entry, err := openRelative(dir, name, 0)
			if err != nil {
				return errors.New("cannot inspect local transfer directory without following links or mounts")
			}
			err = checkTree(entry, source)
			entry.Close()
			if err != nil {
				return err
			}
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return errors.New("cannot read local transfer directory")
		}
	}
}
