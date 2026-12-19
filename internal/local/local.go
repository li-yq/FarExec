// Package local manages jobs owned by one Executor connection.
package local

import (
	"context"
	"crypto/rand"
	"math"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"farexec/internal/jobs"
	"farexec/internal/rpc"
)

const (
	maxTimeoutMS = math.MaxInt64 / int64(time.Millisecond)
	errClosed    = rpc.PublicError("local executor is closed")
)

type commandStore interface {
	Command(name, workdir string, argv []string) (*exec.Cmd, func(), error)
}

// Backend owns one named executor's processes and logs for a single RPC connection.
type Backend struct {
	store  commandStore
	mu     sync.Mutex
	closed bool
	jobs   map[string]*job
	order  []*job
	active sync.WaitGroup

	completed         []*job
	completedLogs     []*job
	completedLogBytes int
	stopLogCleanup    chan struct{}
	logCleanupDone    chan struct{}
}

func New(store commandStore) *Backend {
	m := &Backend{
		store: store, jobs: make(map[string]*job),
		stopLogCleanup: make(chan struct{}), logCleanupDone: make(chan struct{}),
	}
	go m.reapLogs()
	return m
}

// Close stops and reaps jobs and waits for their log streams and locks to close.
func (m *Backend) Close() {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		close(m.stopLogCleanup)
	}
	order := slices.Clone(m.order)
	m.mu.Unlock()

	for _, j := range order {
		j.stop(jobs.Cancelled)
	}
	m.active.Wait()
	<-m.logCleanupDone
}

func (m *Backend) Start(ctx context.Context, p jobs.StartParams) (jobs.Snapshot, error) {
	if len(p.Options) != 0 {
		return jobs.Snapshot{}, rpc.PublicError("local execution does not accept options")
	}
	var timeout time.Duration
	if p.TimeoutMS != nil {
		if *p.TimeoutMS <= 0 || *p.TimeoutMS > maxTimeoutMS {
			return jobs.Snapshot{}, rpc.PublicError("timeout_ms must be a positive duration in milliseconds")
		}
		timeout = time.Duration(*p.TimeoutMS) * time.Millisecond
	}
	if err := ctx.Err(); err != nil {
		return jobs.Snapshot{}, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return jobs.Snapshot{}, errClosed
	}
	m.active.Add(1)
	m.mu.Unlock()

	j, err := m.launch(ctx, p)
	if err != nil {
		m.active.Done()
		return jobs.Snapshot{}, err
	}

	m.mu.Lock()
	receipt := jobs.Snapshot{}
	closed := m.closed
	if !closed {
		for {
			j.id = "j-" + strings.ToLower(rand.Text())
			if m.jobs[j.id] == nil {
				break
			}
		}
		j.executor = p.Executor
		receipt = j.summary()
		m.jobs[j.id] = j
		m.order = append(m.order, j)
	}
	m.mu.Unlock()
	if closed {
		j.stop(jobs.Cancelled)
	}
	go func() {
		defer m.active.Done()
		j.run(timeout)
		m.complete(j)
	}()
	if closed {
		return jobs.Snapshot{}, errClosed
	}
	return receipt, nil
}

func (m *Backend) launch(ctx context.Context, p jobs.StartParams) (*job, error) {
	cmd, release, err := m.store.Command(p.Instance, p.Workdir, []string{"/bin/bash", "-c", p.Command})
	if err != nil {
		return nil, rpc.PublicError(err.Error())
	}
	if err := ctx.Err(); err != nil {
		release()
		return nil, err
	}
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		release()
		return nil, errClosed
	}
	j, err := startJob(p.Instance, cmd, release)
	if err != nil {
		release()
	}
	return j, err
}

func (m *Backend) lookup(p jobs.JobParams) (*job, error) {
	if p.Instance == "" || p.JobID == "" {
		return nil, rpc.PublicError("instance and job_id are required")
	}
	m.mu.Lock()
	j := m.jobs[p.JobID]
	m.mu.Unlock()
	if j == nil || j.instance != p.Instance {
		return nil, rpc.PublicError("local job unavailable for this instance and connection")
	}
	return j, nil
}

func (m *Backend) Poll(ctx context.Context, p jobs.PollParams) (jobs.Snapshot, error) {
	var cursor uint64
	if p.Cursor != "" {
		var err error
		cursor, err = strconv.ParseUint(p.Cursor, 10, 64)
		if err != nil || strconv.FormatUint(cursor, 10) != p.Cursor {
			return jobs.Snapshot{}, errLogCursor
		}
	}
	j, err := m.lookup(p.JobParams)
	if err != nil {
		return jobs.Snapshot{}, err
	}
	return j.poll(ctx, cursor, time.Duration(p.WaitMS)*time.Millisecond, p.WaitFor == "completion")
}

func (m *Backend) Cancel(_ context.Context, p jobs.JobParams) (jobs.Snapshot, error) {
	j, err := m.lookup(p)
	if err != nil {
		return jobs.Snapshot{}, err
	}
	return j.stop(jobs.Cancelled), nil
}

func (m *Backend) List(ctx context.Context, query jobs.ListQuery) ([]jobs.Snapshot, error) {
	m.mu.Lock()
	order := slices.Clone(m.order)
	m.mu.Unlock()

	var result []jobs.Snapshot
	for _, j := range order {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if query.Instance != "" && j.instance != query.Instance {
			continue
		}
		j.mu.Lock()
		snapshot := j.summary()
		j.mu.Unlock()
		if query.Matches(snapshot) {
			result = append(result, snapshot)
		}
	}
	return query.Page(result), nil
}
