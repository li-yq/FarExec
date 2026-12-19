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
	Instance    string
	Status      string
	SubmittedAt time.Time
	Anchor      [3]string
	Scope       string
}

// ListQuery is the portion of each backend's ordered results needed by the
// merged page. After is an exclusive boundary, even if its job is gone.
type ListQuery struct {
	Instance string
	Status   string
	After    *Snapshot
	Limit    int
}

func (q ListQuery) Matches(s Snapshot) bool {
	if q.Instance != "" && s.Instance != q.Instance {
		return false
	}
	if q.Status == "active" {
		if Terminal(s.Status) {
			return false
		}
	} else if q.Status != "" && q.Status != s.Status {
		return false
	}
	return q.After == nil || CompareNewest(s, *q.After) > 0
}

func CompareNewest(a, b Snapshot) int {
	return cmp.Or(b.SubmittedAt.Compare(a.SubmittedAt),
		cmp.Compare(a.Instance, b.Instance), cmp.Compare(a.Executor, b.Executor), cmp.Compare(a.JobID, b.JobID))
}

func (q ListQuery) Page(snapshots []Snapshot) []Snapshot {
	slices.SortFunc(snapshots, CompareNewest)
	if q.Limit > 0 && len(snapshots) > q.Limit {
		return snapshots[:q.Limit]
	}
	return snapshots
}

func (m *Manager) list(ctx context.Context, p listParams) (listResult, error) {
	if p.Instance != "" && !instanceName.MatchString(p.Instance) {
		return listResult{}, rpc.PublicError("invalid instance name")
	}
	switch p.Status {
	case "", "active", Queued, Running, Exited, Cancelled, TimedOut, Failed:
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

	query := ListQuery{Instance: p.Instance, Status: p.Status, Limit: limit + 1}
	if p.Cursor != "" {
		var cursor listCursor
		data, err := base64.RawURLEncoding.DecodeString(p.Cursor)
		if err != nil || json.Unmarshal(data, &cursor) != nil ||
			cursor.Instance != p.Instance || cursor.Status != p.Status ||
			cursor.Anchor[2] == "" || cursor.SubmittedAt.IsZero() || cursor.Scope != m.cursorScope {
			return listResult{}, errListCursor
		}
		query.After = &Snapshot{
			Instance: cursor.Anchor[0], Executor: cursor.Anchor[1], JobID: cursor.Anchor[2],
			SubmittedAt: cursor.SubmittedAt,
		}
	}

	var snapshots []Snapshot
	for _, backend := range m.backends {
		snap, err := backend.List(ctx, query)
		if err != nil {
			return listResult{}, err
		}
		snapshots = append(snapshots, snap...)
	}
	snapshots = query.Page(snapshots)

	result := listResult{Scope: "executor_connection", Jobs: make([]summary, 0, min(limit, len(snapshots)))}
	if m.persistent || m.shared {
		result.Scope = "remote_jobs"
	}
	if len(snapshots) > limit {
		anchor := snapshots[limit-1]
		cursor, err := json.Marshal(listCursor{
			Instance: p.Instance, Status: p.Status, SubmittedAt: anchor.SubmittedAt,
			Anchor: [3]string{anchor.Instance, anchor.Executor, anchor.JobID}, Scope: m.cursorScope,
		})
		if err != nil {
			return listResult{}, err
		}
		result.NextCursor = base64.RawURLEncoding.EncodeToString(cursor)
		snapshots = snapshots[:limit]
	}
	for _, s := range snapshots {
		result.Jobs = append(result.Jobs, summary{
			Instance: s.Instance, Executor: s.Executor, JobID: s.JobID, Status: s.Status, ExitCode: s.ExitCode,
			PollError: s.PollError, SubmittedAt: s.SubmittedAt, StartedAt: s.StartedAt, FinishedAt: s.FinishedAt,
		})
	}
	return result, nil
}
