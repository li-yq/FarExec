package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"farexec/internal/jobs"
	"farexec/internal/resource"
	"farexec/internal/transfer"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const maxExecutorPollWait = 5 * time.Minute

// Keep JSON numbers exact when forwarding backend options through MCP.
type execOptions map[string]any

func (o *execOptions) UnmarshalJSON(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	return decoder.Decode((*map[string]any)(o))
}

type execInput struct {
	Target      string       `json:"target" jsonschema:"Instance URI such as remote://prep@alpha."`
	Command     string       `json:"command"`
	Workdir     *string      `json:"workdir,omitempty"`
	Executor    *string      `json:"executor,omitempty"`
	Options     *execOptions `json:"options,omitempty"`
	YieldTimeMS *int64       `json:"yield_time_ms,omitempty" jsonschema:"Time to wait in milliseconds. Zero returns the submission receipt."`
	WaitFor     *string      `json:"wait_for,omitempty" jsonschema:"Wait for output (the default) or completion."`
	TimeoutMS   *int64       `json:"timeout_ms,omitempty" jsonschema:"Job runtime limit in milliseconds."`
}

type pollInput struct {
	Job         string  `json:"job" jsonschema:"Job URI returned by remote_exec, remote_transfer or remote_jobs."`
	Cursor      *string `json:"cursor,omitempty" jsonschema:"Log cursor for a remote command job."`
	YieldTimeMS *int64  `json:"yield_time_ms,omitempty"`
	WaitFor     *string `json:"wait_for,omitempty" jsonschema:"Wait for output or transfer progress (the default), or wait for completion."`
}

type cancelInput struct {
	Job string `json:"job" jsonschema:"Job URI returned by remote_exec, remote_transfer or remote_jobs."`
}

type jobsInput struct {
	Target *string `json:"target,omitempty" jsonschema:"Remote or instance URI. Omit to list transfers on this gateway."`
	Status *string `json:"status,omitempty" jsonschema:"Status filter. For command jobs active includes queued, running and unconfirmed submissions."`
	Limit  *int    `json:"limit,omitempty"`
	Cursor *string `json:"cursor,omitempty" jsonschema:"List cursor from the previous page of the same query."`
}

type jobSnapshot struct {
	Instance        string `json:"instance"`
	Executor        string `json:"executor,omitempty"`
	JobID           string `json:"job_id"`
	Status          string `json:"status"`
	ExitCode        *int   `json:"exit_code"`
	Output          string `json:"output"`
	NextCursor      string `json:"next_cursor"`
	OutputEOF       bool   `json:"output_eof"`
	OutputExpired   bool   `json:"output_expired,omitempty" jsonschema:"Completed local output was evicted. Job status and exit code still apply."`
	CancelRequested bool   `json:"cancel_requested"`
	Truncated       bool   `json:"truncated,omitempty"`
	Job             string `json:"job"`
	PollError       string `json:"poll_error,omitempty" jsonschema:"The job fields contain the last confirmed snapshot when polling fails."`
}

type jobSummary struct {
	Instance    string `json:"instance"`
	Executor    string `json:"executor,omitempty"`
	JobID       string `json:"job_id"`
	Status      string `json:"status,omitempty"`
	ExitCode    *int   `json:"exit_code"`
	SubmittedAt string `json:"submitted_at,omitempty"`
	StartedAt   string `json:"started_at,omitempty"`
	FinishedAt  string `json:"finished_at,omitempty"`
	Job         string `json:"job"`
	PollError   string `json:"poll_error,omitempty"`
}

type jobsResult struct {
	Jobs       []jobSummary `json:"jobs"`
	NextCursor string       `json:"next_cursor,omitempty"`
	Target     string       `json:"target"`
	Scope      string       `json:"scope"`
}

type transferJobsResult struct {
	Jobs       []transfer.Snapshot `json:"jobs"`
	NextCursor string              `json:"next_cursor,omitempty"`
	Scope      string              `json:"scope"`
}

type jobParams struct {
	Instance string `json:"instance"`
	Executor string `json:"executor,omitempty"`
	JobID    string `json:"job_id"`
}

type pollParams struct {
	jobParams
	Cursor  *string `json:"cursor,omitempty"`
	WaitMS  int64   `json:"wait_ms"`
	WaitFor string  `json:"wait_for"`
}

func (d *discovery) addJobTools(server *mcp.Server) {
	snapshotSchema := eitherSchema[jobSnapshot, transfer.Snapshot]()
	mcp.AddTool(server, &mcp.Tool{Name: "remote_exec", Description: "Start a command in an instance and optionally wait for output."}, d.exec)
	mcp.AddTool(server, &mcp.Tool{Name: "remote_poll", Description: "Wait for job output, transfer progress, or completion.", OutputSchema: snapshotSchema}, d.poll)
	mcp.AddTool(server, &mcp.Tool{
		Name: "remote_jobs", Description: "List visible command jobs on a remote or transfers on this gateway.",
		OutputSchema: eitherSchema[jobsResult, transferJobsResult](),
	}, d.jobs)
	mcp.AddTool(server, &mcp.Tool{Name: "remote_cancel", Description: "Request cancellation of a job or transfer.", OutputSchema: snapshotSchema}, d.cancelJob)
}

func eitherSchema[A, B any]() *jsonschema.Schema {
	a, err := jsonschema.For[A](nil)
	if err != nil {
		panic(err)
	}
	b, err := jsonschema.For[B](nil)
	if err != nil {
		panic(err)
	}
	return &jsonschema.Schema{Type: "object", OneOf: []*jsonschema.Schema{a, b}}
}

func parseJob(raw string) (string, jobParams, error) {
	if rest, ok := strings.CutPrefix(raw, "job://"); ok {
		u, err := resource.Parse("remote://" + rest)
		if err == nil && u.Instance != "" && u.String() == "remote://"+rest {
			path := strings.TrimPrefix(u.Path, "/")
			executor, id, hasExecutor := strings.Cut(path, "/")
			if !hasExecutor {
				// Older Executors issued references with only the job ID.
				executor, id = "", path
			}
			if id != "" && !strings.Contains(id, "/") && (!hasExecutor || executor != "") &&
				strings.IndexFunc(path, func(r rune) bool { return r < ' ' || r == 0x7f }) < 0 {
				return u.Remote, jobParams{Instance: u.Instance, Executor: executor, JobID: id}, nil
			}
		}
	}
	return "", jobParams{}, errors.New("job must be a job URI such as job://prep@alpha/local/j-123")
}

func jobURI(remote string, p jobParams) (string, error) {
	path := "/" + p.JobID
	if p.Executor != "" {
		path = "/" + p.Executor + path
	}
	u := resource.URI{Remote: remote, Instance: p.Instance, Path: path}
	job := "job://" + strings.TrimPrefix(u.String(), "remote://")
	alias, parsed, err := parseJob(job)
	if err != nil || alias != remote || parsed != p {
		return "", errors.New("remote RPC returned an invalid job identity")
	}
	return job, nil
}

func validJobStatus(status string) bool {
	return status == jobs.Queued || status == jobs.Running || jobs.Terminal(status)
}

func (s *jobSnapshot) setJob(remote string, expected jobParams) error {
	if s.NextCursor == "" || s.Instance != expected.Instance ||
		expected.Executor != "" && s.Executor != expected.Executor || expected.JobID != "" && s.JobID != expected.JobID {
		return errors.New("remote RPC returned an invalid job snapshot")
	}
	if !validJobStatus(s.Status) {
		return errors.New("remote RPC returned an invalid job status")
	}
	var err error
	s.Job, err = jobURI(remote, jobParams{Instance: s.Instance, Executor: s.Executor, JobID: s.JobID})
	return err
}

func (d *discovery) yieldDuration(ms *int64) (time.Duration, error) {
	if ms == nil {
		return min(d.defaultYield, d.maxYield), nil
	}
	if *ms < 0 {
		return 0, errors.New("yield_time_ms must be nonnegative")
	}
	return time.Duration(min(*ms, d.maxYield.Milliseconds())) * time.Millisecond, nil
}

func parseWaitFor(waitFor *string) (string, error) {
	if waitFor == nil {
		return "output", nil
	}
	switch *waitFor {
	case "output", "completion":
		return *waitFor, nil
	default:
		return "", errors.New("wait_for must be output or completion")
	}
}

func (d *discovery) exec(ctx context.Context, _ *mcp.CallToolRequest, input execInput) (*mcp.CallToolResult, jobSnapshot, error) {
	u, err := parseInstanceTarget(input.Target)
	if err != nil {
		return nil, jobSnapshot{}, err
	}
	yield, err := d.yieldDuration(input.YieldTimeMS)
	if err != nil {
		return nil, jobSnapshot{}, err
	}
	waitFor, err := parseWaitFor(input.WaitFor)
	if err != nil {
		return nil, jobSnapshot{}, err
	}
	deadline := time.Now().Add(yield)
	params := struct {
		Instance  string       `json:"instance"`
		Command   string       `json:"command"`
		Workdir   *string      `json:"workdir,omitempty"`
		Executor  *string      `json:"executor,omitempty"`
		Options   *execOptions `json:"options,omitempty"`
		TimeoutMS *int64       `json:"timeout_ms,omitempty"`
	}{u.Instance, input.Command, input.Workdir, input.Executor, input.Options, input.TimeoutMS}
	var result jobSnapshot
	if err := d.call(ctx, u.Remote, "exec.start", params, &result); err != nil {
		return nil, jobSnapshot{}, err
	}
	if err := result.setJob(u.Remote, jobParams{Instance: u.Instance}); err != nil {
		return nil, jobSnapshot{}, err
	}
	hasOutput := result.Output != "" || result.OutputEOF || result.Truncated
	if time.Until(deadline) <= 0 || result.PollError != "" ||
		hasOutput && (waitFor == "output" || jobs.Terminal(result.Status)) {
		return nil, result, nil
	}
	var cursor *string
	if waitFor == "output" {
		cursor = &result.NextCursor
	}
	// Completion polling reads from the beginning, including any output
	// in the submission receipt.
	polled, err := d.pollUntil(ctx, deadline, u.Remote, pollParams{
		jobParams: jobParams{Instance: u.Instance, Executor: result.Executor, JobID: result.JobID},
		Cursor:    cursor,
		WaitFor:   waitFor,
	}, result)
	return nil, polled, err
}

func (d *discovery) poll(ctx context.Context, _ *mcp.CallToolRequest, input pollInput) (*mcp.CallToolResult, any, error) {
	yield, err := d.yieldDuration(input.YieldTimeMS)
	if err != nil {
		return nil, nil, err
	}
	waitFor, err := parseWaitFor(input.WaitFor)
	if err != nil {
		return nil, nil, err
	}
	if strings.HasPrefix(input.Job, "transfer://") {
		if input.Cursor != nil && *input.Cursor != "" {
			return nil, nil, errors.New("transfer polling does not accept a cursor")
		}
		result, err := d.transfers.Poll(ctx, input.Job, yield, waitFor)
		return nil, result, err
	}
	remote, ref, err := parseJob(input.Job)
	if err != nil {
		return nil, nil, err
	}
	result, err := d.pollUntil(ctx, time.Now().Add(yield), remote, pollParams{
		jobParams: ref,
		Cursor:    input.Cursor,
		WaitFor:   waitFor,
	}, jobSnapshot{})
	return nil, result, err
}

func (d *discovery) pollUntil(ctx context.Context, deadline time.Time, remote string, params pollParams, last jobSnapshot) (jobSnapshot, error) {
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	// Reserve part of the RPC timeout for transport and response encoding.
	maxWait := min(d.pollWait, maxExecutorPollWait)
	if d.timeout > 0 {
		maxWait = min(maxWait, d.timeout/2)
	}
	startCursor := "0"
	if params.Cursor != nil && *params.Cursor != "" {
		startCursor = *params.Cursor
	}
	for {
		params.WaitMS = max(0, min(time.Until(deadline), maxWait).Milliseconds())
		var snapshot jobSnapshot
		err := d.call(ctx, remote, "exec.poll", params, &snapshot)
		if err == nil {
			err = snapshot.setJob(remote, params.jobParams)
		}
		if err != nil {
			if last.Job == "" {
				return jobSnapshot{}, err
			}
			last.PollError = err.Error()
			return last, nil
		}
		if jobs.Terminal(snapshot.Status) || snapshot.PollError != "" || params.WaitMS == 0 || time.Until(deadline) < time.Millisecond ||
			params.WaitFor == "output" && (snapshot.Output != "" || snapshot.OutputEOF || snapshot.Truncated || snapshot.NextCursor != startCursor) {
			return snapshot, nil
		}
		// Every poll reads from the caller's cursor. Intermediate snapshots may
		// be discarded while waiting for completion without losing their logs.
		params.Executor = snapshot.Executor
		last = snapshot
	}
}

func (d *discovery) jobs(ctx context.Context, _ *mcp.CallToolRequest, input jobsInput) (*mcp.CallToolResult, any, error) {
	if input.Target == nil {
		var status, cursor string
		var limit int
		if input.Status != nil {
			status = *input.Status
		}
		if input.Cursor != nil {
			cursor = *input.Cursor
		}
		if input.Limit != nil {
			limit = *input.Limit
		}
		jobs, next, err := d.transfers.List(status, limit, cursor)
		if err != nil {
			return nil, nil, err
		}
		if jobs == nil {
			jobs = []transfer.Snapshot{}
		}
		return nil, transferJobsResult{Jobs: jobs, NextCursor: next, Scope: "gateway_transfers"}, nil
	}
	u, err := parseScopeTarget(*input.Target)
	if err != nil {
		return nil, nil, err
	}
	params := struct {
		Instance string  `json:"instance,omitempty"`
		Status   *string `json:"status,omitempty"`
		Limit    *int    `json:"limit,omitempty"`
		Cursor   *string `json:"cursor,omitempty"`
	}{u.Instance, input.Status, input.Limit, input.Cursor}
	var result jobsResult
	if err := d.call(ctx, u.Remote, "exec.list", params, &result); err != nil {
		return nil, nil, err
	}
	for i := range result.Jobs {
		s := &result.Jobs[i]
		if u.Instance != "" && s.Instance != u.Instance {
			return nil, nil, errors.New("remote RPC returned a job outside the requested instance")
		}
		if !validJobStatus(s.Status) && (s.Status != "" || s.PollError == "") {
			return nil, nil, errors.New("remote RPC returned an invalid job status")
		}
		var err error
		s.Job, err = jobURI(u.Remote, jobParams{Instance: s.Instance, Executor: s.Executor, JobID: s.JobID})
		if err != nil {
			return nil, nil, err
		}
	}
	if result.Jobs == nil {
		result.Jobs = []jobSummary{}
	}
	result.Target = *input.Target
	switch result.Scope {
	case "": // Older Executors only list jobs from their own RPC connection.
		result.Scope = "executor_connection"
	case "executor_connection", "remote_jobs":
	default:
		return nil, nil, errors.New("remote RPC returned an invalid job list scope")
	}
	return nil, result, nil
}

func (d *discovery) cancelJob(ctx context.Context, _ *mcp.CallToolRequest, input cancelInput) (*mcp.CallToolResult, any, error) {
	if strings.HasPrefix(input.Job, "transfer://") {
		result, err := d.transfers.Cancel(input.Job)
		return nil, result, err
	}
	remote, ref, err := parseJob(input.Job)
	if err != nil {
		return nil, nil, err
	}
	var result jobSnapshot
	if err := d.call(ctx, remote, "exec.cancel", ref, &result); err != nil {
		return nil, nil, err
	}
	if err := result.setJob(remote, ref); err != nil {
		return nil, nil, err
	}
	return nil, result, nil
}
