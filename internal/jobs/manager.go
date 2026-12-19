package jobs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"path"
	"regexp"
	"strings"

	"farexec/internal/rpc"
)

var instanceName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

type Manager struct {
	defaultName string
	backends    map[string]Backend
	persistent  bool
	shared      bool
	cursorScope string
}

func NewManager(defaultName string, backends map[string]Backend, persistent bool) *Manager {
	m := &Manager{defaultName: defaultName, backends: backends, persistent: persistent}
	if !persistent {
		m.cursorScope = rand.Text()
	}
	return m
}

// ShareAcrossConnections gives local jobs server-wide visibility and binds
// mixed list cursors to the lifetime of the shared manager.
func (m *Manager) ShareAcrossConnections() {
	m.shared = true
	m.cursorScope = rand.Text()
}

func decode(raw json.RawMessage, dst any) error {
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

func (m *Manager) backend(name string) (Backend, error) {
	b, ok := m.backends[name]
	if !ok {
		return nil, rpc.PublicError("unknown executor")
	}
	return b, nil
}

func (m *Manager) backendForJob(p *JobParams) (Backend, error) {
	if p.Executor == "" {
		// Older callers sent the job ID alone. Only local jobs can have
		// such references. Persistent jobs always require an executor.
		if m.persistent {
			return nil, rpc.PublicError("executor is required for this job")
		}
		p.Executor = m.defaultName
	}
	return m.backend(p.Executor)
}

func (m *Manager) Handle(ctx context.Context, method string, raw json.RawMessage) (any, error) {
	switch method {
	case "exec.start":
		var p StartParams
		if err := decode(raw, &p); err != nil {
			return nil, err
		}
		if !instanceName.MatchString(p.Instance) {
			return nil, rpc.PublicError("invalid instance name")
		}
		if strings.TrimSpace(p.Command) == "" || strings.ContainsRune(p.Command, 0) {
			return nil, rpc.PublicError("command must be nonempty and cannot contain NUL")
		}
		if p.Workdir != "" && (!path.IsAbs(p.Workdir) || strings.ContainsRune(p.Workdir, 0)) {
			return nil, rpc.PublicError("workdir must be an absolute path without NUL")
		}
		if p.Executor == "" {
			p.Executor = m.defaultName
		}
		b, err := m.backend(p.Executor)
		if err != nil {
			return nil, err
		}
		return b.Start(ctx, p)
	case "exec.poll":
		var p PollParams
		if err := decode(raw, &p); err != nil {
			return nil, err
		}
		if p.WaitMS < 0 || p.WaitMS > 300_000 {
			return nil, rpc.PublicError("wait_ms must be between 0 and 300000")
		}
		if p.WaitFor != "" && p.WaitFor != "output" && p.WaitFor != "completion" {
			return nil, rpc.PublicError("wait_for must be output or completion")
		}
		b, err := m.backendForJob(&p.JobParams)
		if err != nil {
			return nil, err
		}
		return b.Poll(ctx, p)
	case "exec.cancel":
		var p JobParams
		if err := decode(raw, &p); err != nil {
			return nil, err
		}
		b, err := m.backendForJob(&p)
		if err != nil {
			return nil, err
		}
		return b.Cancel(ctx, p)
	case "exec.list":
		var p listParams
		if err := decode(raw, &p); err != nil {
			return nil, err
		}
		return m.list(ctx, p)
	default:
		return nil, rpc.ErrMethodNotFound
	}
}
