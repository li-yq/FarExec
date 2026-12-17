// Package local manages jobs owned by one Executor connection.
package local

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"math"
	"os/exec"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"farexec/internal/instance"
	"farexec/internal/rpc"
)

const (
	defaultListLimit = 50
	maxListLimit     = 100
	maxWaitMS        = 300_000
	maxTimeoutMS     = math.MaxInt64 / int64(time.Millisecond)
	errClosed        = rpc.PublicError("local executor is closed")
)

var instanceName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

type commandStore interface {
	CheckExecutor(string) error
	Command(name, workdir string, argv []string) (*exec.Cmd, func(), error)
}

// Manager owns the processes and log buffers for a single RPC connection.
type Manager struct {
	store  commandStore
	mu     sync.Mutex
	closed bool
	jobs   map[string]*job
	order  []*job
	active sync.WaitGroup
}

func New(store *instance.Store) *Manager {
	return newManager(store)
}

func newManager(store commandStore) *Manager {
	return &Manager{store: store, jobs: make(map[string]*job)}
}

// Close stops and reaps jobs and waits for their log streams and locks to close.
func (m *Manager) Close() {
	m.mu.Lock()
	m.closed = true
	jobs := m.order
	m.mu.Unlock()

	for _, j := range jobs {
		j.stop(cancelled)
	}
	m.active.Wait()
}

type startParams struct {
	Instance  string                     `json:"instance"`
	Command   string                     `json:"command"`
	Workdir   string                     `json:"workdir"`
	Executor  string                     `json:"executor"`
	Options   map[string]json.RawMessage `json:"options"`
	TimeoutMS *int64                     `json:"timeout_ms"`
}

type jobParams struct {
	Instance string `json:"instance"`
	JobID    string `json:"job_id"`
}

type pollParams struct {
	jobParams
	Cursor  string `json:"cursor"`
	WaitMS  int64  `json:"wait_ms"`
	WaitFor string `json:"wait_for"`
}

type listParams struct {
	Instance string `json:"instance"`
	Status   status `json:"status"`
	Limit    *int   `json:"limit"`
	Cursor   string `json:"cursor"`
}

type listResult struct {
	Jobs       []snapshot `json:"jobs"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

func decodeParams(raw json.RawMessage, dst any) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil
	}
	if raw[0] == '{' && json.Valid(raw) {
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		if decoder.Decode(dst) == nil {
			return nil
		}
	}
	return rpc.PublicError("invalid exec parameters")
}

func (m *Manager) Handle(ctx context.Context, method string, raw json.RawMessage) (any, error) {
	switch method {
	case "exec.start":
		var p startParams
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		return m.start(ctx, p)
	case "exec.poll":
		var p pollParams
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		return m.poll(ctx, p)
	case "exec.cancel":
		var p jobParams
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		j, err := m.lookup(p)
		if err != nil {
			return nil, err
		}
		return j.stop(cancelled), nil
	case "exec.list":
		var p listParams
		if err := decodeParams(raw, &p); err != nil {
			return nil, err
		}
		return m.list(p)
	default:
		return nil, rpc.ErrMethodNotFound
	}
}

func (m *Manager) start(ctx context.Context, p startParams) (snapshot, error) {
	if !instanceName.MatchString(p.Instance) {
		return snapshot{}, rpc.PublicError("invalid instance name")
	}
	if strings.TrimSpace(p.Command) == "" || strings.ContainsRune(p.Command, 0) {
		return snapshot{}, rpc.PublicError("command must be nonempty and cannot contain NUL")
	}
	if p.Workdir != "" && (!path.IsAbs(p.Workdir) || strings.ContainsRune(p.Workdir, 0)) {
		return snapshot{}, rpc.PublicError("workdir must be an absolute path without NUL")
	}
	if len(p.Options) != 0 {
		return snapshot{}, rpc.PublicError("local execution does not accept options")
	}
	var timeout time.Duration
	if p.TimeoutMS != nil {
		if *p.TimeoutMS <= 0 || *p.TimeoutMS > maxTimeoutMS {
			return snapshot{}, rpc.PublicError("timeout_ms must be a positive duration in milliseconds")
		}
		timeout = time.Duration(*p.TimeoutMS) * time.Millisecond
	}
	if err := ctx.Err(); err != nil {
		return snapshot{}, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return snapshot{}, errClosed
	}
	m.active.Add(1)
	m.mu.Unlock()

	j, err := m.launch(ctx, p)
	if err != nil {
		m.active.Done()
		return snapshot{}, err
	}

	m.mu.Lock()
	receipt := snapshot{}
	closed := m.closed
	if !closed {
		for {
			j.id = "j-" + strings.ToLower(rand.Text())
			if m.jobs[j.id] == nil {
				break
			}
		}
		j.index = len(m.order)
		receipt = j.summary()
		m.jobs[j.id] = j
		m.order = append(m.order, j)
	}
	m.mu.Unlock()
	if closed {
		j.stop(cancelled)
	}
	go func() {
		defer m.active.Done()
		j.run(timeout)
	}()
	if closed {
		return snapshot{}, errClosed
	}
	return receipt, nil
}

func (m *Manager) launch(ctx context.Context, p startParams) (*job, error) {
	if err := m.store.CheckExecutor(p.Executor); err != nil {
		return nil, rpc.PublicError(err.Error())
	}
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

func (m *Manager) lookup(p jobParams) (*job, error) {
	if !instanceName.MatchString(p.Instance) || p.JobID == "" {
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

func (m *Manager) poll(ctx context.Context, p pollParams) (snapshot, error) {
	if p.WaitMS < 0 || p.WaitMS > maxWaitMS {
		return snapshot{}, rpc.PublicError("wait_ms must be between 0 and 300000")
	}
	if p.WaitFor != "" && p.WaitFor != "output" && p.WaitFor != "completion" {
		return snapshot{}, rpc.PublicError("wait_for must be output or completion")
	}
	var cursor uint64
	if p.Cursor != "" {
		var err error
		cursor, err = strconv.ParseUint(p.Cursor, 10, 64)
		if err != nil || strconv.FormatUint(cursor, 10) != p.Cursor {
			return snapshot{}, errLogCursor
		}
	}
	j, err := m.lookup(p.jobParams)
	if err != nil {
		return snapshot{}, err
	}
	return j.poll(ctx, cursor, time.Duration(p.WaitMS)*time.Millisecond, p.WaitFor == "completion")
}

func (m *Manager) list(p listParams) (listResult, error) {
	if p.Instance != "" && !instanceName.MatchString(p.Instance) {
		return listResult{}, rpc.PublicError("invalid instance name")
	}
	switch p.Status {
	case "", running, exited, cancelled, timedOut:
	default:
		return listResult{}, rpc.PublicError("invalid local job status")
	}
	limit := defaultListLimit
	if p.Limit != nil {
		limit = *p.Limit
		if limit < 1 || limit > maxListLimit {
			return listResult{}, rpc.PublicError("limit must be between 1 and 100")
		}
	}

	m.mu.Lock()
	jobs := m.order
	var anchor *job
	if p.Cursor != "" {
		parts := strings.Split(p.Cursor, ":")
		if len(parts) == 4 && parts[0] == "list" && parts[2] == p.Instance && parts[3] == string(p.Status) {
			anchor = m.jobs[parts[1]]
		}
	}
	m.mu.Unlock()

	if p.Cursor != "" {
		if anchor == nil {
			return listResult{}, rpc.PublicError("invalid list cursor for this query and connection")
		}
		jobs = jobs[:anchor.index]
	}
	result := listResult{Jobs: make([]snapshot, 0, min(limit, len(jobs)))}
	for i := len(jobs) - 1; i >= 0; i-- {
		j := jobs[i]
		if p.Instance != "" && j.instance != p.Instance {
			continue
		}
		j.mu.Lock()
		s := j.summary()
		j.mu.Unlock()
		if p.Status != "" && s.Status != p.Status {
			continue
		}
		if len(result.Jobs) == limit {
			last := result.Jobs[limit-1].JobID
			result.NextCursor = "list:" + last + ":" + p.Instance + ":" + string(p.Status)
			break
		}
		result.Jobs = append(result.Jobs, s)
	}
	return result, nil
}
