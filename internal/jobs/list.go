package jobs

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"slices"
	"time"

	"farexec/internal/rpc"
)

const (
	defaultListLimit = 50
	maxListLimit     = 100
	errListCursor    = rpc.PublicError("invalid list cursor for this query and connection")
)

type listParams struct {
	Instance string `json:"instance"`
	Status   string `json:"status"`
	Limit    *int   `json:"limit"`
	Cursor   string `json:"cursor"`
}

type summary struct {
	Instance    string     `json:"instance"`
	Executor    string     `json:"executor"`
	JobID       string     `json:"job_id"`
	Status      string     `json:"status,omitempty"`
	ExitCode    *int       `json:"exit_code"`
	PollError   string     `json:"poll_error,omitempty"`
	SubmittedAt time.Time  `json:"submitted_at"`
	StartedAt   *time.Time `json:"started_at,omitempty"`
	FinishedAt  *time.Time `json:"finished_at,omitempty"`
}

type listResult struct {
	Jobs       []summary `json:"jobs"`
	NextCursor string    `json:"next_cursor,omitempty"`
	Scope      string    `json:"scope"`
}

type listCursor struct {
	Instance string
	Status   string
	Anchor   [3]string
}

func listKey(s Snapshot) [3]string {
	return [3]string{s.Instance, s.Executor, s.JobID}
}

func (m *Manager) list(ctx context.Context, p listParams) (listResult, error) {
	if p.Instance != "" && !instanceName.MatchString(p.Instance) {
		return listResult{}, rpc.PublicError("invalid instance name")
	}
	switch p.Status {
	case "", Queued, Running, Exited, Cancelled, TimedOut, Failed:
	default:
		return listResult{}, rpc.PublicError("invalid job status")
	}

	limit := defaultListLimit
	if p.Limit != nil {
		limit = *p.Limit
		if limit < 1 || limit > maxListLimit {
			return listResult{}, rpc.PublicError("limit must be between 1 and 100")
		}
	}

	var cursor listCursor
	if p.Cursor != "" {
		data, err := base64.RawURLEncoding.DecodeString(p.Cursor)
		if err != nil || json.Unmarshal(data, &cursor) != nil ||
			cursor.Instance != p.Instance || cursor.Status != p.Status || cursor.Anchor[2] == "" {
			return listResult{}, errListCursor
		}
	}

	var snapshots []Snapshot
	for _, backend := range m.backends {
		snap, err := backend.List(ctx, p.Instance)
		if err != nil {
			return listResult{}, err
		}
		snapshots = append(snapshots, snap...)
	}
	slices.SortFunc(snapshots, func(a, b Snapshot) int {
		return cmp.Or(b.SubmittedAt.Compare(a.SubmittedAt),
			cmp.Compare(a.Instance, b.Instance), cmp.Compare(a.Executor, b.Executor), cmp.Compare(a.JobID, b.JobID))
	})
	if p.Cursor != "" {
		i := slices.IndexFunc(snapshots, func(s Snapshot) bool { return listKey(s) == cursor.Anchor })
		if i < 0 {
			return listResult{}, errListCursor
		}
		snapshots = snapshots[i+1:]
	}

	result := listResult{Scope: "executor_connection", Jobs: make([]summary, 0, min(limit, len(snapshots)))}
	if m.persistent {
		result.Scope = "remote_jobs"
	}
	var anchor [3]string
	for _, s := range snapshots {
		if p.Status != "" && s.Status != p.Status {
			continue
		}
		if len(result.Jobs) == limit {
			cursor, err := json.Marshal(listCursor{Instance: p.Instance, Status: p.Status, Anchor: anchor})
			if err != nil {
				return listResult{}, err
			}
			result.NextCursor = base64.RawURLEncoding.EncodeToString(cursor)
			break
		}
		anchor = listKey(s)
		result.Jobs = append(result.Jobs, summary{
			Instance: s.Instance, Executor: s.Executor, JobID: s.JobID, Status: s.Status, ExitCode: s.ExitCode,
			PollError: s.PollError, SubmittedAt: s.SubmittedAt, StartedAt: s.StartedAt, FinishedAt: s.FinishedAt,
		})
	}
	return result, nil
}
