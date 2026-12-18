package slurm

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"farexec/internal/rpc"
	"golang.org/x/sys/unix"
)

const (
	recordName = "job.json"
	scriptName = "run.sh"
	logName    = "output.log"
)

type jobKey struct {
	instance string
	id       string
}

type record struct {
	Instance, Executor, ID, Comment string
	NativeID, Cluster               string
	SubmissionClusters              []string
	SubmittedAt, ObservedAt         time.Time
	StartedAt, FinishedAt           *time.Time
	SlurmSubmittedAt                *time.Time
	Status                          string
	ExitCode                        *int
	CancelRequested, Rejected       bool
}

func (r record) key() jobKey { return jobKey{instance: r.Instance, id: r.ID} }

func openStorage(path string) (*os.File, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("job storage path must be absolute")
	}
	const flags = unix.O_DIRECTORY | unix.O_NOFOLLOW | unix.O_CLOEXEC
	fd, err := unix.Open("/", unix.O_PATH|flags, 0)
	if err != nil {
		return nil, err
	}
	for part := range strings.SplitSeq(strings.TrimPrefix(filepath.Clean(path), "/"), "/") {
		if part == "" {
			continue
		}
		next, err := unix.Openat(fd, part, unix.O_PATH|flags, 0)
		unix.Close(fd)
		if err != nil {
			return nil, err
		}
		fd = next
	}
	dir, err := unix.Openat(fd, ".", unix.O_RDONLY|flags, 0)
	unix.Close(fd)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(dir), "Slurm jobs"), nil
}

func openDir(parent *os.File, name string, create bool) (*os.File, error) {
	if create {
		err := unix.Mkdirat(int(parent.Fd()), name, 0700)
		if err != nil && !errors.Is(err, unix.EEXIST) {
			return nil, err
		}
	}
	fd, err := unix.Openat(int(parent.Fd()), name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), name), nil
}

func openFile(dir *os.File, name string, flags int) (*os.File, error) {
	fd, err := unix.Openat(int(dir.Fd()), name, flags|unix.O_NOFOLLOW|unix.O_CLOEXEC|unix.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil || stat.Mode&unix.S_IFMT != unix.S_IFREG || stat.Nlink != 1 {
		unix.Close(fd)
		return nil, errors.New("invalid job storage file")
	}
	return os.NewFile(uintptr(fd), name), nil
}

func (b *Backend) executorDir(instance string, create bool) (string, *os.File, error) {
	path, err := b.store.JobInstanceDir(instance, create)
	if err != nil {
		return "", nil, err
	}
	dir, err := openStorage(path)
	if err != nil {
		return "", nil, err
	}
	defer dir.Close()
	executorDir, err := openDir(dir, b.name, create)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", nil, errStorage
	}
	if err == nil && create && dir.Sync() != nil {
		executorDir.Close()
		return "", nil, errStorage
	}
	return filepath.Join(path, b.name), executorDir, err
}

func (b *Backend) jobDir(key jobKey) (*os.File, error) {
	if !validSegment.MatchString(key.instance) || !validSegment.MatchString(key.id) {
		return nil, errJobUnavailable
	}
	_, dir, err := b.executorDir(key.instance, false)
	if err != nil {
		return nil, errJobUnavailable
	}
	defer dir.Close()
	jobDir, err := openDir(dir, key.id, false)
	if err != nil {
		return nil, errJobUnavailable
	}
	return jobDir, nil
}

func (b *Backend) prepare(r record, script string) (string, error) {
	path, executorDir, err := b.executorDir(r.Instance, true)
	if err != nil {
		return "", storageError(err)
	}
	defer executorDir.Close()
	// Mkdirat without EEXIST handling prevents a job ID from ever being reused.
	if err := unix.Mkdirat(int(executorDir.Fd()), r.ID, 0700); err != nil {
		return "", errStorage
	}
	dir, err := openDir(executorDir, r.ID, false)
	if err != nil {
		return "", errStorage
	}
	defer dir.Close()
	if err := createFile(dir, scriptName, script); err != nil {
		return "", errStorage
	}
	if err := createFile(dir, logName, ""); err != nil {
		return "", errStorage
	}
	if err := saveRecord(dir, r); err != nil || executorDir.Sync() != nil {
		return "", errStorage
	}
	return filepath.Join(path, r.ID), nil
}

func storageError(err error) error {
	var pathError *os.PathError
	var errno unix.Errno
	if errors.As(err, &pathError) || errors.As(err, &errno) {
		return errStorage
	}
	return rpc.PublicError(err.Error())
}

func createFile(dir *os.File, name, content string) error {
	file, err := openFile(dir, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL)
	if err != nil {
		return err
	}
	_, writeErr := io.WriteString(file, content)
	syncErr := file.Sync()
	closeErr := file.Close()
	return errors.Join(writeErr, syncErr, closeErr)
}

func saveRecord(dir *os.File, r record) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	temp := ".job-" + rand.Text()
	defer unix.Unlinkat(int(dir.Fd()), temp, 0)
	if err := createFile(dir, temp, string(data)); err != nil {
		return err
	}
	if err := unix.Renameat(int(dir.Fd()), temp, int(dir.Fd()), recordName); err != nil {
		return err
	}
	return dir.Sync()
}

func (b *Backend) readRecord(dir *os.File, key jobKey) (record, error) {
	file, err := openFile(dir, recordName, unix.O_RDONLY)
	if err != nil {
		return record{}, err
	}
	defer file.Close()
	var r record
	data, err := io.ReadAll(io.LimitReader(file, 64<<10))
	if err != nil || json.Unmarshal(data, &r) != nil ||
		r.key() != key || r.Executor != b.name || r.Comment != "farexec-"+key.id ||
		r.SubmittedAt.IsZero() || (r.NativeID != "" && !validNativeID.MatchString(r.NativeID)) ||
		(r.Cluster != "" && !validNamedCluster(r.Cluster)) {
		return record{}, errStorage
	}
	for _, cluster := range r.SubmissionClusters {
		if !validCluster.MatchString(cluster) {
			return record{}, errStorage
		}
	}
	return r, nil
}

func (b *Backend) load(key jobKey) (record, error) {
	dir, err := b.jobDir(key)
	if err != nil {
		return record{}, err
	}
	defer dir.Close()
	r, err := b.readRecord(dir, key)
	if err != nil {
		return record{}, errJobUnavailable
	}
	return r, nil
}

func (b *Backend) lookup(key jobKey) (record, error) {
	r, err := b.load(key)
	if r.Rejected {
		return record{}, errJobUnavailable
	}
	return r, err
}

func (b *Backend) update(ctx context.Context, key jobKey, change func(*record) error) (record, error) {
	dir, err := b.jobDir(key)
	if err != nil {
		return record{}, err
	}
	defer dir.Close()
	lock, err := openFile(dir, ".lock", unix.O_RDWR|unix.O_CREAT)
	if err != nil {
		return record{}, errStorage
	}
	defer lock.Close()
	for {
		if err := ctx.Err(); err != nil {
			return record{}, err
		}
		err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if err == nil {
			break
		}
		if err != unix.EWOULDBLOCK && err != unix.EINTR {
			return record{}, errStorage
		}
		if err := pause(ctx, 25*time.Millisecond); err != nil {
			return record{}, err
		}
	}
	r, err := b.readRecord(dir, key)
	if err != nil {
		return record{}, errStorage
	}
	if err := change(&r); err != nil {
		return r, err
	}
	if err := saveRecord(dir, r); err != nil {
		return r, errStorage
	}
	return r, nil
}

func (b *Backend) records(instance string) ([]record, error) {
	instances := []string{instance}
	if instance == "" {
		var err error
		instances, err = b.store.JobInstances()
		if err != nil {
			return nil, err
		}
	}
	var records []record
	for _, instance := range instances {
		rows, err := b.instanceRecords(instance)
		if err != nil {
			return nil, err
		}
		records = append(records, rows...)
	}
	return records, nil
}

func (b *Backend) instanceRecords(instance string) ([]record, error) {
	_, dir, err := b.executorDir(instance, false)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	// Use the descriptor for type checks even when dirents have no type.
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return nil, errStorage
	}
	var records []record
	for _, name := range names {
		if !validSegment.MatchString(name) {
			continue
		}
		key := jobKey{instance: instance, id: name}
		jobDir, err := openDir(dir, key.id, false)
		if errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) || errors.Is(err, unix.ENOENT) {
			continue
		}
		if err != nil {
			return nil, errStorage
		}
		r, err := b.readRecord(jobDir, key)
		jobDir.Close()
		if errors.Is(err, os.ErrNotExist) {
			// Submission preparation has not published its intent yet.
			continue
		}
		if err != nil {
			return nil, errStorage
		}
		if !r.Rejected {
			records = append(records, r)
		}
	}
	return records, nil
}
