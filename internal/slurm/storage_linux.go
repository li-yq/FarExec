package slurm

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"farexec/internal/jobs"
	"farexec/internal/rpc"
	"golang.org/x/sys/unix"
)

const (
	recordName    = "job.json"
	scriptName    = "run.sh"
	logName       = "output.log"
	activeBucket  = "active"
	doneBucket    = "done"
	jobDateLayout = "20060102"
)

var errIDCollision = errors.New("Slurm job ID already exists")
var validJobID = regexp.MustCompile(`^[0-9]{8}-[a-z0-9]+$`)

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
	// Atomic replacement may unlink an already open read-only record snapshot.
	if err := unix.Fstat(fd, &stat); err != nil || stat.Mode&unix.S_IFMT != unix.S_IFREG ||
		(stat.Nlink != 1 && !(name == recordName && flags == unix.O_RDONLY && stat.Nlink == 0)) {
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
	if !validSegment.MatchString(key.instance) || !validJobID.MatchString(key.id) {
		return nil, errJobUnavailable
	}
	_, dir, err := b.executorDir(key.instance, false)
	if err != nil {
		return nil, errJobUnavailable
	}
	defer dir.Close()
	// Jobs can only move from active to done. Read in that order so a
	// concurrent move between the two lookups cannot hide the record.
	for _, bucket := range []string{activeBucket, doneBucket} {
		parent, err := openDir(dir, bucket, false)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, errStorage
		}
		child, err := openDir(parent, key.id, false)
		_ = parent.Close()
		if !errors.Is(err, os.ErrNotExist) {
			if err != nil {
				return nil, errJobUnavailable
			}
			return child, nil
		}
	}
	return nil, errJobUnavailable
}

func (b *Backend) prepare(r record, script string) (string, error) {
	path, executorDir, err := b.executorDir(r.Instance, true)
	if err != nil {
		return "", storageError(err)
	}
	defer executorDir.Close()
	active, err := openDir(executorDir, activeBucket, true)
	if err != nil {
		return "", errStorage
	}
	defer active.Close()
	done, err := openDir(executorDir, doneBucket, true)
	if err != nil {
		return "", errStorage
	}
	defer done.Close()
	// Only published directories are submission intents. A crash during
	// preparation leaves a private sibling outside both job buckets.
	stage := ".prepare-" + r.ID
	if err := unix.Mkdirat(int(executorDir.Fd()), stage, 0700); errors.Is(err, unix.EEXIST) {
		return "", errIDCollision
	} else if err != nil {
		return "", errStorage
	}
	// The stage reserves this ID against other submitters. Check active
	// before done so a concurrent terminal move cannot hide an existing job.
	for _, bucket := range []*os.File{active, done} {
		var stat unix.Stat_t
		err := unix.Fstatat(int(bucket.Fd()), r.ID, &stat, unix.AT_SYMLINK_NOFOLLOW)
		if err == nil {
			if unix.Unlinkat(int(executorDir.Fd()), stage, unix.AT_REMOVEDIR) != nil {
				return "", errStorage
			}
			return "", errIDCollision
		}
		if !errors.Is(err, unix.ENOENT) {
			return "", errStorage
		}
	}
	dir, err := openDir(executorDir, stage, false)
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
	if err := saveRecord(dir, r); err != nil {
		return "", errStorage
	}
	// Published jobs are nonempty directories, so rename cannot replace one.
	if err := unix.Renameat(int(executorDir.Fd()), stage, int(active.Fd()), r.ID); err != nil {
		return "", errStorage
	}
	// Make both sides of the rename durable before sbatch can run.
	if err := errors.Join(active.Sync(), executorDir.Sync()); err != nil {
		return "", errStorage
	}
	return filepath.Join(path, activeBucket, r.ID), nil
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
		r.SubmittedAt.IsZero() || !strings.HasPrefix(key.id, jobDay(r.SubmittedAt)+"-") ||
		(r.NativeID != "" && !validNativeID.MatchString(r.NativeID)) ||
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
	if r.Rejected || jobs.Terminal(r.Status) {
		b.moveToDone(key)
	}
	return r, nil
}

// moveToDone runs after the terminal record is durable. A failed move leaves
// that record visible in active so listing can retry it later.
func (b *Backend) moveToDone(key jobKey) {
	if err := b.renameToDone(key); err != nil {
		slog.Warn("could not move terminal Slurm job to done", "executor", b.name, "instance", key.instance, "job", key.id, "error", err)
	}
}

func (b *Backend) renameToDone(key jobKey) error {
	_, dir, err := b.executorDir(key.instance, false)
	if err != nil {
		return err
	}
	defer dir.Close()
	active, err := openDir(dir, activeBucket, false)
	if err != nil {
		return err
	}
	defer active.Close()
	done, err := openDir(dir, doneBucket, false)
	if err != nil {
		return err
	}
	defer done.Close()
	if err := unix.Renameat(int(active.Fd()), key.id, int(done.Fd()), key.id); err != nil {
		if errors.Is(err, unix.ENOENT) {
			// Another connection may already have moved the same job.
			moved, lookupErr := openDir(done, key.id, false)
			if lookupErr == nil {
				return moved.Close()
			}
		}
		return err
	}
	return errors.Join(done.Sync(), active.Sync())
}
