package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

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
	YieldTimeMS *int64       `json:"yield_time_ms,omitempty" jsonschema:"Time to wait for output in milliseconds. Zero returns the submission receipt."`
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
	Status *string `json:"status,omitempty"`
	Limit  *int    `json:"limit,omitempty"`
	Cursor *string `json:"cursor,omitempty" jsonschema:"List cursor from the previous page of the same query."`
}

type jobSnapshot struct {
	Instance        string `json:"instance"`
	JobID           string `json:"job_id"`
	Status          string `json:"status"`
	ExitCode        *int   `json:"exit_code"`
	Output          string `json:"output"`
	NextCursor      string `json:"next_cursor"`
	OutputEOF       bool   `json:"output_eof"`
	CancelRequested bool   `json:"cancel_requested"`
	Truncated       bool   `json:"truncated,omitempty"`
	Job             string `json:"job"`
}

type execResult struct {
	jobSnapshot
	PollError string `json:"poll_error,omitempty" jsonschema:"Polling failed after submission. The other fields contain the last confirmed job snapshot."`
}

type jobsResult struct {
	Jobs       []jobSnapshot `json:"jobs"`
	NextCursor string        `json:"next_cursor,omitempty"`
	Target     string        `json:"target"`
	Scope      string        `json:"scope"`
}

type transferJobsResult struct {
	Jobs       []transfer.Snapshot `json:"jobs"`
	NextCursor string              `json:"next_cursor,omitempty"`
	Scope      string              `json:"scope"`
}

type jobParams struct {
	Instance string `json:"instance"`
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
		Name: "remote_jobs", Description: "List jobs scoped to an executor connection or transfers on this gateway.",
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

func parseJob(raw string) (resource.URI, string, error) {
	if rest, ok := strings.CutPrefix(raw, "job://"); ok {
		u, err := resource.Parse("remote://" + rest)
		id := strings.TrimPrefix(u.Path, "/")
		if err == nil && u.Instance != "" && id != "" && !strings.Contains(id, "/") &&
			strings.IndexFunc(id, func(r rune) bool { return r < ' ' || r == 0x7f }) < 0 && u.String() == "remote://"+rest {
			return u, id, nil
		}
	}
	return resource.URI{}, "", errors.New("job must be a job URI such as job://prep@alpha/j-123")
}

func (s *jobSnapshot) setJob(remote, instance, id string) error {
	u := resource.URI{Remote: remote, Instance: s.Instance, Path: "/" + s.JobID}
	job := "job://" + strings.TrimPrefix(u.String(), "remote://")
	parsed, _, err := parseJob(job)
	if err != nil || parsed != u || instance != "" && s.Instance != instance || id != "" && s.JobID != id || s.NextCursor == "" {
		return errors.New("remote RPC returned an invalid job snapshot")
	}
	switch s.Status {
	case "running", "exited", "cancelled", "timed_out":
	default:
		return errors.New("remote RPC returned an invalid job status")
	}
	s.Job = job
	return nil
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

func (d *discovery) exec(ctx context.Context, _ *mcp.CallToolRequest, input execInput) (*mcp.CallToolResult, execResult, error) {
	u, err := parseInstanceTarget(input.Target)
	if err != nil {
		return nil, execResult{}, err
	}
	yield, err := d.yieldDuration(input.YieldTimeMS)
	if err != nil {
		return nil, execResult{}, err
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
	var result execResult
	if err := d.call(ctx, u.Remote, "exec.start", params, &result.jobSnapshot); err != nil {
		return nil, execResult{}, err
	}
	if err := result.setJob(u.Remote, u.Instance, ""); err != nil {
		return nil, execResult{}, err
	}
	if time.Until(deadline) <= 0 || result.OutputEOF {
		return nil, result, nil
	}
	polled, err := d.pollUntil(ctx, deadline, u.Remote, pollParams{
		jobParams: jobParams{Instance: u.Instance, JobID: result.JobID},
		Cursor:    &result.NextCursor,
		WaitFor:   "output",
	})
	if polled.Job != "" {
		result.jobSnapshot = polled
	}
	if err != nil {
		result.PollError = err.Error()
	}
	return nil, result, nil
}

func (d *discovery) poll(ctx context.Context, _ *mcp.CallToolRequest, input pollInput) (*mcp.CallToolResult, any, error) {
	yield, err := d.yieldDuration(input.YieldTimeMS)
	if err != nil {
		return nil, nil, err
	}
	waitFor := "output"
	if input.WaitFor != nil {
		waitFor = *input.WaitFor
	}
	if waitFor != "output" && waitFor != "completion" {
		return nil, nil, errors.New("wait_for must be output or completion")
	}
	if strings.HasPrefix(input.Job, "transfer://") {
		if input.Cursor != nil && *input.Cursor != "" {
			return nil, nil, errors.New("transfer polling does not accept a cursor")
		}
		result, err := d.transfers.Poll(ctx, input.Job, yield, waitFor)
		return nil, result, err
	}
	u, id, err := parseJob(input.Job)
	if err != nil {
		return nil, nil, err
	}
	result, err := d.pollUntil(ctx, time.Now().Add(yield), u.Remote, pollParams{
		jobParams: jobParams{Instance: u.Instance, JobID: id},
		Cursor:    input.Cursor,
		WaitFor:   waitFor,
	})
	return nil, result, err
}

func (d *discovery) pollUntil(ctx context.Context, deadline time.Time, remote string, params pollParams) (jobSnapshot, error) {
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	// Reserve part of the RPC timeout for transport and response encoding.
	maxWait := min(d.pollWait, d.timeout/2, maxExecutorPollWait)
	var last jobSnapshot
	startCursor := "0"
	if params.Cursor != nil && *params.Cursor != "" {
		startCursor = *params.Cursor
	}
	for {
		params.WaitMS = max(0, min(time.Until(deadline), maxWait).Milliseconds())
		var snapshot jobSnapshot
		if err := d.call(ctx, remote, "exec.poll", params, &snapshot); err != nil {
			return last, err
		}
		if err := snapshot.setJob(remote, params.Instance, params.JobID); err != nil {
			return last, err
		}
		if snapshot.Status != "running" || params.WaitMS == 0 || time.Until(deadline) < time.Millisecond ||
			params.WaitFor == "output" && (snapshot.Output != "" || snapshot.OutputEOF || snapshot.Truncated || snapshot.NextCursor != startCursor) {
			return snapshot, nil
		}
		// Every poll reads from the caller's cursor. Intermediate snapshots may
		// be discarded while waiting for completion without losing their logs.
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
		if err := result.Jobs[i].setJob(u.Remote, u.Instance, ""); err != nil {
			return nil, nil, err
		}
	}
	if result.Jobs == nil {
		result.Jobs = []jobSnapshot{}
	}
	result.Target = *input.Target
	result.Scope = "executor_connection"
	return nil, result, nil
}

func (d *discovery) cancelJob(ctx context.Context, _ *mcp.CallToolRequest, input cancelInput) (*mcp.CallToolResult, any, error) {
	if strings.HasPrefix(input.Job, "transfer://") {
		result, err := d.transfers.Cancel(input.Job)
		return nil, result, err
	}
	u, id, err := parseJob(input.Job)
	if err != nil {
		return nil, nil, err
	}
	var result jobSnapshot
	if err := d.call(ctx, u.Remote, "exec.cancel", jobParams{Instance: u.Instance, JobID: id}, &result); err != nil {
		return nil, nil, err
	}
	if err := result.setJob(u.Remote, u.Instance, id); err != nil {
		return nil, nil, err
	}
	return nil, result, nil
}
