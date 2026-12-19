package instance

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	metadataName  = "metadata.json"
	workspaceName = "workspace"
	jobsName      = "jobs"
	activityLock  = ".activity.lock"
	metadataLock  = ".metadata.lock"
	fileWriteLock = ".file-write.lock"
	createLock    = ".create.lock"
)

func (s *Store) initRoot() error {
	root, err := s.openRoot(true)
	if err != nil {
		return err
	}
	if err := root.Close(); err != nil || s.workspaceRoot == "" {
		return err
	}
	workspaces, err := s.openWorkspaceRoot(true)
	if err != nil {
		return err
	}
	return workspaces.Close()
}

func (s *Store) openRoot(create bool) (*os.File, error) {
	return openStorageRoot(s.root, "instances root", create)
}

func (s *Store) openWorkspaceRoot(create bool) (*os.File, error) {
	return openStorageRoot(s.workspaceRoot, "workspace root", create)
}

// Open each directory relative to the previous one. No component can be
// redirected by a symlink, including during creation of the configured root.
func openStorageRoot(path, label string, create bool) (*os.File, error) {
	const flags = unix.O_CLOEXEC | unix.O_DIRECTORY | unix.O_NOFOLLOW
	fd, err := unix.Open("/", unix.O_PATH|flags, 0)
	if err != nil {
		return nil, errors.New("cannot open " + label)
	}
	for component := range strings.SplitSeq(strings.TrimPrefix(path, "/"), "/") {
		if component == "" {
			continue
		}
		next, err := unix.Openat(fd, component, unix.O_PATH|flags, 0)
		if create && errors.Is(err, unix.ENOENT) {
			if err = unix.Mkdirat(fd, component, 0700); err == nil || errors.Is(err, unix.EEXIST) {
				next, err = unix.Openat(fd, component, unix.O_PATH|flags, 0)
			}
		}
		_ = unix.Close(fd)
		if err != nil {
			return nil, errors.New("cannot open " + label)
		}
		fd = next
	}
	root, err := unix.Openat(fd, ".", unix.O_RDONLY|flags, 0)
	_ = unix.Close(fd)
	if err != nil {
		return nil, errors.New("cannot open " + label)
	}
	return os.NewFile(uintptr(root), label), nil
}

func openAt(dir *os.File, name string, flags int) (*os.File, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, flags|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func openRegular(dir *os.File, name string, flags int) (*os.File, error) {
	file, err := openAt(dir, name, flags|unix.O_NONBLOCK)
	if err != nil {
		return nil, err
	}
	var info unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &info); err != nil || info.Mode&unix.S_IFMT != unix.S_IFREG || info.Nlink > 1 {
		_ = file.Close()
		return nil, errors.New("invalid instance storage file")
	}
	return file, nil
}

func lock(dir *os.File, name string, flags, mode int) (*os.File, error) {
	file, err := openRegular(dir, name, unix.O_RDWR|flags)
	if err != nil {
		return nil, errors.New("cannot open instance lock")
	}
	for {
		err = unix.Flock(int(file.Fd()), mode)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		_ = file.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, errBusy
		}
		return nil, errors.New("cannot lock instance")
	}
	return file, nil
}

func openInstance(root *os.File, name string) (*os.File, error) {
	dir, err := openAt(root, name, unix.O_RDONLY|unix.O_DIRECTORY)
	if errors.Is(err, unix.ENOENT) {
		return nil, errNotFound
	}
	if err != nil {
		return nil, errors.New("cannot open instance directory")
	}
	return dir, nil
}

func (s *Store) openInstance(name string) (*os.File, error) {
	if !validName(name) {
		return nil, errInvalidName
	}
	root, err := s.openRoot(false)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return openInstance(root, name)
}

func readMetadata(dir *os.File) (metadata, error) {
	file, err := openRegular(dir, metadataName, unix.O_RDONLY)
	if errors.Is(err, unix.ENOENT) {
		return metadata{}, errNotFound
	}
	if err != nil {
		return metadata{}, errors.New("cannot open instance metadata")
	}
	defer file.Close()
	var m *metadata
	data, err := io.ReadAll(file)
	if err != nil || json.Unmarshal(data, &m) != nil || m == nil {
		return metadata{}, errors.New("cannot read instance metadata")
	}
	return *m, nil
}

func writeMetadata(dir *os.File, m metadata) error {
	name := ".metadata-" + rand.Text()
	file, err := openAt(dir, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL)
	if err != nil {
		return err
	}
	fd := int(dir.Fd())
	defer unix.Unlinkat(fd, name, 0)
	err = json.NewEncoder(file).Encode(m)
	if err == nil {
		err = file.Sync()
	}
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := unix.Renameat(fd, name, fd, metadataName); err != nil {
		return err
	}
	return dir.Sync()
}

func (s *Store) create(name, description string) (record, error) {
	if !validName(name) {
		return record{}, errInvalidName
	}
	root, err := s.openRoot(false)
	if err != nil {
		return record{}, err
	}
	defer root.Close()
	guard, err := lock(root, createLock, unix.O_CREAT, unix.LOCK_EX)
	if err != nil {
		return record{}, err
	}
	defer guard.Close()

	fd := int(root.Fd())
	var info unix.Stat_t
	if err := unix.Fstatat(fd, name, &info, unix.AT_SYMLINK_NOFOLLOW); err == nil {
		return record{}, errExists
	} else if !errors.Is(err, unix.ENOENT) {
		return record{}, errors.New("cannot check instance name")
	}
	stage := ".create-" + rand.Text()
	errCreate := errors.New("cannot create instance")
	if err := unix.Mkdirat(fd, stage, 0700); err != nil {
		return record{}, errCreate
	}
	defer unix.Unlinkat(fd, stage, unix.AT_REMOVEDIR)
	dir, err := openAt(root, stage, unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return record{}, errCreate
	}
	defer dir.Close()
	published := false
	defer func() {
		if !published {
			fd := int(dir.Fd())
			for _, name := range []string{metadataName, activityLock, metadataLock} {
				_ = unix.Unlinkat(fd, name, 0)
			}
			_ = unix.Unlinkat(fd, workspaceName, unix.AT_REMOVEDIR)
		}
	}()
	m := metadata{Description: description}
	if err := initializeInstance(dir, m, s.workspaceRoot == ""); err != nil {
		return record{}, errCreate
	}
	if s.workspaceRoot != "" {
		workspaces, err := s.openWorkspaceRoot(false)
		if err != nil {
			return record{}, err
		}
		defer workspaces.Close()
		parent := int(workspaces.Fd())
		if err := unix.Mkdirat(parent, name, 0700); err != nil {
			if errors.Is(err, unix.EEXIST) {
				return record{}, errors.New("instance workspace already exists")
			}
			return record{}, errors.New("cannot create instance workspace")
		}
		defer func() {
			if !published {
				_ = unix.Unlinkat(parent, name, unix.AT_REMOVEDIR)
			}
		}()
		if err := workspaces.Sync(); err != nil {
			return record{}, errors.New("cannot save instance workspace")
		}
	}
	if err := unix.Renameat(fd, stage, fd, name); err != nil {
		return record{}, errCreate
	}
	published = true
	if err := root.Sync(); err != nil {
		return record{}, errCreate
	}
	return s.record(name, m), nil
}

func initializeInstance(dir *os.File, m metadata, embeddedWorkspace bool) error {
	if embeddedWorkspace {
		if err := unix.Mkdirat(int(dir.Fd()), workspaceName, 0700); err != nil {
			return err
		}
	}
	for _, name := range []string{activityLock, metadataLock} {
		file, err := openAt(dir, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL)
		if err != nil {
			return err
		}
		if err := file.Close(); err != nil {
			return err
		}
	}
	return writeMetadata(dir, m)
}

func (s *Store) list(archived bool) (instanceList, error) {
	records, err := s.listInstances()
	if err != nil {
		return instanceList{}, err
	}
	return instanceList{Instances: slices.DeleteFunc(records, func(r record) bool {
		return r.Archived != archived
	})}, nil
}

// JobInstanceDir resolves an instance's job storage path. Writable access
// requires an active instance and creates the job directory if needed.
func (s *Store) JobInstanceDir(name string, writable bool) (string, error) {
	dir, err := s.openInstance(name)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	if writable {
		active, err := lock(dir, activityLock, 0, unix.LOCK_SH)
		if err != nil {
			return "", err
		}
		defer active.Close()
	}
	m, err := readMetadata(dir)
	if err != nil {
		return "", err
	}
	if writable && m.Archived {
		return "", errArchived
	}
	if writable {
		err := unix.Mkdirat(int(dir.Fd()), jobsName, 0700)
		if err != nil && !errors.Is(err, unix.EEXIST) {
			return "", errors.New("cannot create instance job storage")
		}
	}
	jobDir, err := openAt(dir, jobsName, unix.O_RDONLY|unix.O_DIRECTORY)
	if err == nil {
		defer jobDir.Close()
	} else if writable || !errors.Is(err, unix.ENOENT) {
		return "", errors.New("cannot open instance job storage")
	}
	if writable && dir.Sync() != nil {
		return "", errors.New("cannot save instance job storage")
	}
	return filepath.Join(s.root, name, jobsName), nil
}

// JobInstances lists active and archived instances in name order.
func (s *Store) JobInstances() ([]string, error) {
	records, err := s.listInstances()
	if err != nil {
		return nil, err
	}
	names := make([]string, len(records))
	for i, r := range records {
		names[i] = r.Name
	}
	return names, nil
}

func (s *Store) listInstances() ([]record, error) {
	root, err := s.openRoot(false)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	// Some filesystems omit directory entry types. Enumerate names and open
	// relative to the descriptor, whose os.File name is only a label.
	names, err := root.Readdirnames(-1)
	if err != nil {
		return nil, errors.New("cannot list instances")
	}
	records := []record{}
	for _, name := range names {
		if !validName(name) {
			continue
		}
		dir, err := openAt(root, name, unix.O_RDONLY|unix.O_DIRECTORY)
		if errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			return nil, errors.New("cannot open instance directory")
		}
		m, err := readMetadata(dir)
		_ = dir.Close()
		if errors.Is(err, errNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		records = append(records, s.record(name, m))
	}
	sort.Slice(records, func(i, j int) bool {
		return records[i].Name < records[j].Name
	})
	return records, nil
}

// BeginSubmission protects publication of the intent and receipt across RPC processes.
func (s *Store) BeginSubmission(name string) (func(), error) {
	dir, err := s.openInstance(name)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	active, err := lock(dir, activityLock, 0, unix.LOCK_SH)
	if err != nil {
		return nil, err
	}
	m, err := readMetadata(dir)
	if err != nil || m.Archived {
		active.Close()
		if err != nil {
			return nil, err
		}
		return nil, errArchived
	}
	return func() { active.Close() }, nil
}

func (s *Store) change(name string, description *string, check ArchiveCheck) (record, error) {
	dir, err := s.openInstance(name)
	if err != nil {
		return record{}, err
	}
	defer dir.Close()
	if description == nil {
		active, err := lock(dir, activityLock, 0, unix.LOCK_EX|unix.LOCK_NB)
		if err != nil {
			return record{}, err
		}
		m, err := readMetadata(dir)
		if err != nil || m.Archived {
			active.Close()
			return s.record(name, m), err
		}
		if check != nil {
			active.Close()
			recheck, err := check(name)
			if err != nil {
				return record{}, err
			}
			active, err = lock(dir, activityLock, 0, unix.LOCK_EX|unix.LOCK_NB)
			if err != nil {
				return record{}, err
			}
			defer active.Close()
			if err := recheck(); err != nil {
				return record{}, err
			}
		} else {
			defer active.Close()
			// An unconfigured caller cannot attest to persistent executor activity.
			jobsDir, err := openAt(dir, jobsName, unix.O_RDONLY|unix.O_DIRECTORY)
			if err == nil {
				defer jobsDir.Close()
				entries, err := jobsDir.ReadDir(-1)
				if err != nil {
					return record{}, errBusy
				}
				for _, entry := range entries {
					if entry.IsDir() {
						return record{}, errBusy
					}
				}
			} else if !errors.Is(err, unix.ENOENT) {
				return record{}, errBusy
			}
		}
	}
	guard, err := lock(dir, metadataLock, 0, unix.LOCK_EX)
	if err != nil {
		return record{}, err
	}
	defer guard.Close()
	m, err := readMetadata(dir)
	if err != nil {
		return record{}, err
	}
	if m.Archived {
		if description != nil {
			return record{}, errArchived
		}
		return s.record(name, m), nil
	}
	if description == nil {
		m.Archived = true
	} else {
		m.Description = *description
	}
	if err := writeMetadata(dir, m); err != nil {
		return record{}, errors.New("cannot save instance metadata")
	}
	return s.record(name, m), nil
}
