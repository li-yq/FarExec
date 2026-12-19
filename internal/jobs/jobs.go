// Package jobs routes remote command jobs to the configured execution backends.
package jobs

import (
	"context"
	"encoding/json"
	"time"
)

const (
	Queued    = "queued"
	Running   = "running"
	Exited    = "exited"
	Cancelled = "cancelled"
	TimedOut  = "timed_out"
	Failed    = "failed"
)

func Terminal(status string) bool {
	switch status {
	case Exited, Cancelled, TimedOut, Failed:
		return true
	default:
		return false
	}
}

type Snapshot struct {
	Instance        string     `json:"instance"`
	Executor        string     `json:"executor"`
	JobID           string     `json:"job_id"`
	Status          string     `json:"status"`
	ExitCode        *int       `json:"exit_code"`
	Output          string     `json:"output"`
	NextCursor      string     `json:"next_cursor"`
	OutputEOF       bool       `json:"output_eof"`
	OutputExpired   bool       `json:"output_expired,omitempty"`
	CancelRequested bool       `json:"cancel_requested"`
	Truncated       bool       `json:"truncated,omitempty"`
	PollError       string     `json:"poll_error,omitempty"`
	SubmittedAt     time.Time  `json:"submitted_at"`
	StartedAt       *time.Time `json:"started_at,omitempty"`
	FinishedAt      *time.Time `json:"finished_at,omitempty"`
}

type StartParams struct {
	Instance  string                     `json:"instance"`
	Command   string                     `json:"command"`
	Workdir   string                     `json:"workdir"`
	Executor  string                     `json:"executor"`
	Options   map[string]json.RawMessage `json:"options"`
	TimeoutMS *int64                     `json:"timeout_ms"`
}

type JobParams struct {
	Instance string `json:"instance"`
	Executor string `json:"executor"`
	JobID    string `json:"job_id"`
}

type PollParams struct {
	JobParams
	Cursor  string `json:"cursor"`
	WaitMS  int64  `json:"wait_ms"`
	WaitFor string `json:"wait_for"`
}

// Backend manages jobs for one configured executor.
type Backend interface {
	Start(context.Context, StartParams) (Snapshot, error)
	Poll(context.Context, PollParams) (Snapshot, error)
	Cancel(context.Context, JobParams) (Snapshot, error)
	List(context.Context, ListQuery) ([]Snapshot, error)
}
