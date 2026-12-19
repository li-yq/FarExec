// Package transfer manages archive streams owned by one Gateway.
package transfer

import (
	"context"
	"crypto/rand"
	"errors"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	running   = "running"
	succeeded = "succeeded"
	failed    = "failed"
	cancelled = "cancelled"

	maxCompletedTransfers = 1024
	defaultListLimit      = 50
	maxListLimit          = 100
)

var errClosed = errors.New("transfer manager is closed")

type Snapshot struct {
	Job              string `json:"job"`
	Status           string `json:"status"`
	BytesTransferred int64  `json:"bytes_transferred"`
	Stage            string `json:"stage,omitempty"`
	Error            string `json:"error,omitempty"`
	Partial          bool   `json:"partial"`
	CancelRequested  bool   `json:"cancel_requested"`
}

type Manager struct {
	prefix    string
	mu        sync.Mutex
	closed    bool
	jobs      map[string]*job
	order     []*job
	completed []*job
	active    sync.WaitGroup
}

func New() *Manager {
	return &Manager{
		prefix: "transfer://" + strings.ToLower(rand.Text()) + "/",
		jobs:   make(map[string]*job),
	}
}

// Start takes ownership of both commands and their ExtraFiles. The context
// and yield budget apply to waiting for the receipt, independently of the job.
func (m *Manager) Start(ctx context.Context, pull, push *exec.Cmd, yield time.Duration) (Snapshot, error) {
	deadline := time.Now().Add(yield)
	j, err := m.submit(pull, push, yield)
	if err != nil {
		return Snapshot{}, err
	}
	return j.wait(ctx, time.Until(deadline), true), nil
}

func (m *Manager) submit(pull, push *exec.Cmd, yield time.Duration) (*job, error) {
	defer closeExtraFiles(pull)
	defer closeExtraFiles(push)
	if yield < 0 {
		return nil, errors.New("transfer yield must be nonnegative")
	}
	if pull == nil || push == nil || pull == push || pull.Process != nil || push.Process != nil {
		return nil, errors.New("transfer requires two unstarted endpoint commands")
	}
	if err := m.reserve(); err != nil {
		return nil, err
	}
	stream, err := launch(pull, push)
	if err != nil {
		m.active.Done()
		return nil, err
	}
	return m.run(func(j *job) { j.run(pull, push, stream) })
}

func (m *Manager) reserve() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return errClosed
	}
	m.active.Add(1)
	return nil
}

func (m *Manager) run(run func(*job)) (*job, error) {
	j := &job{
		snapshot: Snapshot{Status: running},
		done:     make(chan struct{}),
		stop:     make(chan struct{}),
	}
	m.mu.Lock()
	closed := m.closed
	if !closed {
		for {
			j.snapshot.Job = m.prefix + strings.ToLower(rand.Text())
			if m.jobs[j.snapshot.Job] == nil {
				break
			}
		}
		j.index = len(m.order)
		m.order = append(m.order, j)
		m.jobs[j.snapshot.Job] = j
	}
	m.mu.Unlock()
	if closed {
		j.cancel()
	}
	go func() {
		defer m.active.Done()
		run(j)
		if !closed {
			m.complete(j)
		}
	}()
	if closed {
		return nil, errClosed
	}
	return j, nil
}

func (m *Manager) Poll(ctx context.Context, ref string, yield time.Duration, waitFor string) (Snapshot, error) {
	if yield < 0 {
		return Snapshot{}, errors.New("transfer yield must be nonnegative")
	}
	if waitFor != "" && waitFor != "output" && waitFor != "completion" {
		return Snapshot{}, errors.New("wait_for must be output or completion")
	}
	j, err := m.lookup(ref)
	if err != nil {
		return Snapshot{}, err
	}
	return j.wait(ctx, yield, waitFor == "completion"), nil
}

func (m *Manager) Cancel(ref string) (Snapshot, error) {
	j, err := m.lookup(ref)
	if err != nil {
		return Snapshot{}, err
	}
	return j.cancel(), nil
}

func (m *Manager) lookup(ref string) (*job, error) {
	m.mu.Lock()
	j := m.jobs[ref]
	m.mu.Unlock()
	if j == nil {
		return nil, errors.New("transfer job unavailable for this gateway")
	}
	return j, nil
}

// List returns jobs in reverse submission order. A cursor is scoped to the
// status filter and Gateway and anchors the page across new submissions.
func (m *Manager) List(status string, limit int, cursor string) ([]Snapshot, string, error) {
	switch status {
	case "", running, succeeded, failed, cancelled:
	default:
		return nil, "", errors.New("invalid transfer job status")
	}
	if limit == 0 {
		limit = defaultListLimit
	}
	if limit < 1 || limit > maxListLimit {
		return nil, "", errors.New("transfer list limit must be between 1 and 100")
	}
	m.mu.Lock()
	jobs := slices.Clone(m.order)
	if cursor != "" {
		ref, filter, ok := strings.Cut(cursor, "|")
		anchor := m.jobs[ref]
		if !ok || filter != status || anchor == nil {
			m.mu.Unlock()
			return nil, "", errors.New("invalid transfer list cursor for this query and gateway")
		}
		jobs = jobs[:anchor.index]
	}
	m.mu.Unlock()

	page := make([]Snapshot, 0, min(limit, len(jobs)))
	for i := len(jobs) - 1; i >= 0; i-- {
		s := jobs[i].summary()
		if status != "" && s.Status != status {
			continue
		}
		if len(page) == limit {
			return page, page[len(page)-1].Job + "|" + status, nil
		}
		page = append(page, s)
	}
	return page, "", nil
}

// Close requests cancellation of active jobs and waits for their cleanup.
func (m *Manager) Close() {
	m.mu.Lock()
	m.closed = true
	jobs := slices.Clone(m.order)
	m.mu.Unlock()
	for _, j := range jobs {
		j.cancel()
	}
	m.active.Wait()
}

// Keep submission order for paging, but retire in completion order.
func (m *Manager) complete(j *job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.completed = append(m.completed, j)
	if len(m.completed) <= maxCompletedTransfers {
		return
	}
	old := m.completed[0]
	m.completed[0] = nil
	m.completed = m.completed[1:]
	delete(m.jobs, old.snapshot.Job)
	m.order = slices.Delete(m.order, old.index, old.index+1)
	for i := old.index; i < len(m.order); i++ {
		m.order[i].index = i
	}
}
