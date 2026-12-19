package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"farexec/internal/rpc"
	"farexec/internal/transfer"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type testHandler func(context.Context, string, json.RawMessage) (any, error)

func connectTools(t *testing.T, d *discovery, handlers map[string]testHandler) *mcp.ClientSession {
	t.Helper()
	d.transfers = transfer.New()
	t.Cleanup(d.transfers.Close)
	d.conns.clients = make(map[string]*rpc.Client)
	d.conns.stop = make(chan struct{})
	for alias, handle := range handlers {
		input, send := io.Pipe()
		output, reply := io.Pipe()
		t.Cleanup(func() {
			send.Close()
			output.Close()
		})
		go func() {
			defer reply.Close()
			defer input.Close()
			_ = rpc.Serve(t.Context(), input, reply, handle)
		}()
		d.conns.clients[alias] = rpc.NewClient(output, send)
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "gateway-test"}, nil)
	d.addInstanceTools(server)
	d.addFileTools(server)
	d.addJobTools(server)
	d.addTransferTool(server)
	client := mcp.NewClient(&mcp.Implementation{Name: "client-test"}, nil)
	clientTransport, serverTransport := mcp.NewInMemoryTransports()
	ss, err := server.Connect(t.Context(), serverTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	session, err := client.Connect(t.Context(), clientTransport, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session
}

func callTool(t *testing.T, session *mcp.ClientSession, name string, arguments any) *mcp.CallToolResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: arguments})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func toolResult[T any](t *testing.T, session *mcp.ClientSession, name string, arguments any) T {
	t.Helper()
	result := callTool(t, session, name, arguments)
	if result.IsError {
		t.Fatalf("%s returned a tool error: %+v", name, result.Content)
	}
	data, err := json.Marshal(result.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var out T
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func checkParams(t *testing.T, got json.RawMessage, want string) {
	t.Helper()
	var a, b map[string]json.RawMessage
	if json.Unmarshal(got, &a) != nil || json.Unmarshal([]byte(want), &b) != nil || !reflect.DeepEqual(a, b) {
		t.Errorf("RPC params = %s, want %s", got, want)
	}
}

func TestInstanceToolRouting(t *testing.T) {
	info := instanceInfo{Name: "prep", Description: "notes", Workdir: "/workspace"}
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}, "beta": {}}, timeout: time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			switch method {
			case "instance.create":
				checkParams(t, params, `{"name":"prep","description":"notes"}`)
				return info, nil
			case "instance.update":
				checkParams(t, params, `{"instance":"prep","description":""}`)
				return nil, rpc.PublicError("instance does not exist")
			case "instance.archive":
				checkParams(t, params, `{"instance":"prep"}`)
				return nil, errors.New("private executor directory")
			}
			t.Errorf("unexpected alpha method %s", method)
			return nil, rpc.ErrMethodNotFound
		},
		"beta": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			if method != "instance.list" {
				t.Errorf("unexpected beta method %s", method)
			}
			checkParams(t, params, `{"archived":true}`)
			archived := info
			archived.Archived = true
			return instanceListResult{Instances: []instanceInfo{archived}}, nil
		},
	})
	created := toolResult[instanceInfo](t, session, "remote_instance_create", map[string]any{
		"target": "remote://alpha", "name": "prep", "description": "notes",
	})
	if created.URI != "remote://prep@alpha" || created.Name != "prep" || created.Workdir != "/workspace" {
		t.Fatalf("unexpected instance: %+v", created)
	}
	listed := toolResult[instanceListResult](t, session, "remote_instance_list", map[string]any{
		"target": "remote://beta", "archived": true,
	})
	if len(listed.Instances) != 1 || listed.Instances[0].URI != "remote://prep@beta" || !listed.Instances[0].Archived {
		t.Fatalf("unexpected instances: %+v", listed)
	}
	for _, tt := range []struct {
		name string
		args map[string]any
		want string
	}{
		{"remote_instance_update", map[string]any{"target": "remote://prep@alpha", "description": ""}, "instance does not exist"},
		{"remote_instance_archive", map[string]any{"target": "remote://prep@alpha"}, "outcome of the operation is unknown"},
		{"remote_instance_archive", map[string]any{"target": "remote://alpha"}, "target must be an instance URI"},
	} {
		result := callTool(t, session, tt.name, tt.args)
		if !result.IsError || len(result.Content) != 1 {
			t.Fatalf("expected a tool error: %+v", result)
		}
		message := result.Content[0].(*mcp.TextContent).Text
		if !strings.Contains(message, tt.want) || strings.Contains(message, "private") {
			t.Errorf("unexpected tool error %q", message)
		}
	}
}

func TestJobToolsPollBudgetAndCursor(t *testing.T) {
	const job = "job://prep@alpha/j-123"
	base := jobSnapshot{Instance: "prep", JobID: "j-123", Status: "running", NextCursor: "0"}
	largeLog := strings.Repeat("log line\n", 20000)
	var polls atomic.Int32
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}}, timeout: time.Second,
		pollWait: 200 * time.Millisecond, maxYield: 350 * time.Millisecond,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			switch method {
			case "exec.start":
				checkParams(t, params, `{"instance":"prep","command":"echo hi","workdir":"/workspace","executor":"configured","options":{"large":9007199254740993},"timeout_ms":500}`)
				return base, nil
			case "exec.poll":
				var p pollParams
				if err := json.Unmarshal(params, &p); err != nil {
					return nil, err
				}
				if p.Instance != "prep" || p.JobID != "j-123" || p.Cursor == nil || *p.Cursor != "7" || p.WaitFor != "completion" {
					t.Errorf("unexpected poll params: %s", params)
				}
				s := base
				if polls.Add(1) == 1 {
					if p.WaitMS != 200 {
						t.Errorf("first wait = %d ms, want poll cap 200 ms", p.WaitMS)
					}
					time.Sleep(time.Duration(p.WaitMS) * time.Millisecond)
					s.Output, s.NextCursor = "earlier", "14"
				} else {
					if p.WaitMS <= 0 || p.WaitMS > 150 {
						t.Errorf("second wait = %d ms, want remaining capped budget up to 150 ms", p.WaitMS)
					}
					s.Status, s.Output, s.NextCursor, s.Truncated = "exited", largeLog, "180007", true
				}
				return s, nil
			case "exec.list":
				var p map[string]json.RawMessage
				_ = json.Unmarshal(params, &p)
				if p["instance"] == nil {
					checkParams(t, params, `{}`)
				} else {
					checkParams(t, params, `{"instance":"prep","status":"running","limit":1,"cursor":"page"}`)
				}
				return map[string]any{"jobs": []jobSnapshot{base}, "next_cursor": "next"}, nil
			case "exec.cancel":
				checkParams(t, params, `{"instance":"prep","job_id":"j-123"}`)
				s := base
				s.CancelRequested = true
				return s, nil
			}
			return nil, rpc.ErrMethodNotFound
		},
	})
	started := toolResult[jobSnapshot](t, session, "remote_exec", map[string]any{
		"target": "remote://prep@alpha", "command": "echo hi", "workdir": "/workspace", "executor": "configured",
		"options": json.RawMessage(`{"large":9007199254740993}`), "timeout_ms": 500, "yield_time_ms": 0,
	})
	if started.Job != job || started.NextCursor != "0" || started.Output != "" || polls.Load() != 0 {
		t.Fatalf("unexpected submission receipt: %+v", started)
	}
	polled := toolResult[jobSnapshot](t, session, "remote_poll", map[string]any{
		"job": job, "cursor": "7", "wait_for": "completion", "yield_time_ms": 2000,
	})
	if polled.Job != job || polled.Output != largeLog || polled.NextCursor != "180007" || !polled.Truncated || polled.OutputEOF || polls.Load() != 2 {
		t.Fatalf("wrong poll result: job=%s output_length=%d cursor=%s truncated=%t eof=%t polls=%d", polled.Job, len(polled.Output), polled.NextCursor, polled.Truncated, polled.OutputEOF, polls.Load())
	}
	for _, args := range []map[string]any{
		{"target": "remote://alpha"},
		{"target": "remote://prep@alpha", "status": "running", "limit": 1, "cursor": "page"},
	} {
		listed := toolResult[jobsResult](t, session, "remote_jobs", args)
		if listed.Scope != "executor_connection" || listed.Target != args["target"] || listed.NextCursor != "next" || len(listed.Jobs) != 1 || listed.Jobs[0].Job != job {
			t.Fatalf("wrong job list: %+v", listed)
		}
	}
	cancelled := toolResult[jobSnapshot](t, session, "remote_cancel", map[string]any{"job": job})
	if cancelled.Job != job || cancelled.Status != "running" || !cancelled.CancelRequested {
		t.Fatalf("unexpected cancel receipt: %+v", cancelled)
	}
	if offline := toolResult[transferJobsResult](t, session, "remote_jobs", nil); offline.Scope != "gateway_transfers" || offline.Jobs == nil || len(offline.Jobs) != 0 {
		t.Fatalf("unexpected gateway job list: %+v", offline)
	}
}

func TestParseJobRejectsInvalidURI(t *testing.T) {
	for _, raw := range []string{
		"remote://prep@alpha/j-1", "transfer://gw/t-1", "job://alpha/j-1", "job://prep@alpha", "job://prep@alpha/",
		"job://prep@Alpha/j-1", "job://prep@alpha/batch/j-1/extra", "job://prep@alpha//j-1", "job://prep@alpha/batch/",
		"job://prep@alpha/x%2Fy/j-1", "job://prep@alpha/batch/x%2Fy", "job://prep@alpha/batch/%00",
		"job://prep@alpha/..", "job://prep@alpha/batch/..", "job://prep@alpha/batch/j-1?q=x", "job://prep@alpha/batch/j-1#frag",
	} {
		if _, _, err := parseJob(raw); err == nil {
			t.Errorf("accepted invalid job URI %q", raw)
		}
	}
}

func TestJobURIEncodesBothSegments(t *testing.T) {
	ref := jobParams{Instance: "Prep", Executor: "batch #1", JobID: "任务%2F"}
	const want = "job://Prep@alpha/batch%20%231/%E4%BB%BB%E5%8A%A1%252F"
	if uri, err := jobURI("alpha", ref); err != nil || uri != want {
		t.Fatalf("job URI = %q, %v, want %q", uri, err, want)
	}
	if remote, parsed, err := parseJob(want); err != nil || remote != "alpha" || parsed != ref {
		t.Fatalf("parsed job = %q, %+v, %v", remote, parsed, err)
	}
}

func TestJobToolsExecutorRoutingAndQueuedWait(t *testing.T) {
	const job = "job://prep@alpha/batch/j-123"
	receipt := jobSnapshot{Instance: "prep", Executor: "batch", JobID: "j-123", Status: "queued", NextCursor: "0"}
	var outputPolls, completionPolls atomic.Int32
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}}, timeout: time.Second,
		pollWait: 100 * time.Millisecond, defaultYield: time.Second, maxYield: time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			switch method {
			case "exec.start":
				checkParams(t, params, `{"instance":"prep","command":":"}`)
				return receipt, nil
			case "exec.poll":
				var p pollParams
				if err := json.Unmarshal(params, &p); err != nil {
					return nil, err
				}
				if p.jobParams != (jobParams{Instance: "prep", Executor: "batch", JobID: "j-123"}) || p.WaitMS <= 0 || p.Cursor == nil {
					t.Errorf("unexpected poll params: %s", params)
					return nil, rpc.PublicError("unexpected poll parameters")
				}
				s := receipt
				switch p.WaitFor {
				case "output":
					if *p.Cursor != "0" {
						t.Errorf("output poll cursor = %q, want 0", *p.Cursor)
					}
					if outputPolls.Add(1) == 2 {
						s.Status, s.Output, s.NextCursor = "running", "ready\n", "6"
					}
				case "completion":
					if *p.Cursor != "6" {
						t.Errorf("completion poll cursor = %q, want 6", *p.Cursor)
					}
					s.NextCursor = "6"
					if completionPolls.Add(1) == 2 {
						s.Status, s.Output, s.NextCursor, s.OutputEOF = "failed", "failed\n", "13", true
					}
				default:
					t.Errorf("unexpected wait mode %q", p.WaitFor)
				}
				return s, nil
			case "exec.cancel":
				checkParams(t, params, `{"instance":"prep","executor":"batch","job_id":"j-123"}`)
				s := receipt
				s.CancelRequested = true
				return s, nil
			}
			return nil, rpc.ErrMethodNotFound
		},
	})
	started := toolResult[jobSnapshot](t, session, "remote_exec", map[string]any{"target": "remote://prep@alpha", "command": ":"})
	if started.Job != job || started.Executor != "batch" || started.Status != "running" || started.Output != "ready\n" || outputPolls.Load() != 2 {
		t.Fatalf("unexpected exec result: %+v, polls=%d", started, outputPolls.Load())
	}
	completed := toolResult[jobSnapshot](t, session, "remote_poll", map[string]any{"job": job, "cursor": "6", "wait_for": "completion"})
	if completed.Job != job || completed.Status != "failed" || completed.Output != "failed\n" || completed.ExitCode != nil || completionPolls.Load() != 2 {
		t.Fatalf("unexpected completion result: %+v, polls=%d", completed, completionPolls.Load())
	}
	cancelled := toolResult[jobSnapshot](t, session, "remote_cancel", map[string]any{"job": job})
	if cancelled.Job != job || cancelled.Status != "queued" || !cancelled.CancelRequested {
		t.Fatalf("unexpected cancel receipt: %+v", cancelled)
	}
}

func TestJobListSummariesAndScope(t *testing.T) {
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}, "beta": {}}, timeout: time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			if method != "exec.list" {
				return nil, rpc.ErrMethodNotFound
			}
			var p struct{ Cursor string }
			if err := json.Unmarshal(params, &p); err != nil {
				return nil, err
			}
			if p.Cursor != "" {
				checkParams(t, params, `{"limit":2,"cursor":"page"}`)
				return json.RawMessage(`{"scope":"remote_jobs","jobs":[
					{"instance":"prep","executor":"batch","job_id":"unconfirmed","exit_code":null,"poll_error":"Slurm submission is unconfirmed"}
				]}`), nil
			}
			checkParams(t, params, `{"limit":2}`)
			return json.RawMessage(`{
				"scope":"remote_jobs","next_cursor":"page","jobs":[
					{"instance":"prep","executor":"batch","job_id":"j-1","status":"queued","exit_code":null,"submitted_at":"2026-12-18T01:02:00Z"},
					{"instance":"run","executor":"local","job_id":"j-1","status":"exited","exit_code":0,"submitted_at":"2026-12-18T01:01:00Z","started_at":"2026-12-18T01:01:01Z","finished_at":"2026-12-18T01:01:02Z"}
				]
			}`), nil
		},
		"beta": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			if method != "exec.list" {
				return nil, rpc.ErrMethodNotFound
			}
			checkParams(t, params, `{"instance":"prep","status":"timed_out"}`)
			return json.RawMessage(`{"scope":"executor_connection","jobs":[]}`), nil
		},
	})
	type listOutput struct {
		Jobs       []map[string]any `json:"jobs"`
		Scope      string           `json:"scope"`
		NextCursor string           `json:"next_cursor"`
	}
	listed := toolResult[listOutput](t, session, "remote_jobs", map[string]any{"target": "remote://alpha", "limit": 2})
	if listed.Scope != "remote_jobs" || listed.NextCursor != "page" || len(listed.Jobs) != 2 {
		t.Fatalf("unexpected job list: %+v", listed)
	}
	want := []map[string]any{
		{"instance": "prep", "executor": "batch", "job_id": "j-1", "job": "job://prep@alpha/batch/j-1", "status": "queued", "exit_code": nil,
			"submitted_at": "2026-12-18T01:02:00Z"},
		{"instance": "run", "executor": "local", "job_id": "j-1", "job": "job://run@alpha/local/j-1", "status": "exited", "exit_code": float64(0),
			"submitted_at": "2026-12-18T01:01:00Z", "started_at": "2026-12-18T01:01:01Z", "finished_at": "2026-12-18T01:01:02Z"},
	}
	if !reflect.DeepEqual(listed.Jobs, want) {
		t.Fatalf("unexpected job summaries: %v", listed.Jobs)
	}
	last := toolResult[listOutput](t, session, "remote_jobs", map[string]any{"target": "remote://alpha", "limit": 2, "cursor": listed.NextCursor})
	unconfirmed := []map[string]any{{
		"instance": "prep", "executor": "batch", "job_id": "unconfirmed", "job": "job://prep@alpha/batch/unconfirmed",
		"exit_code": nil, "poll_error": "Slurm submission is unconfirmed",
	}}
	if last.Scope != "remote_jobs" || last.NextCursor != "" || !reflect.DeepEqual(last.Jobs, unconfirmed) {
		t.Fatalf("unexpected last page: %+v", last)
	}
	empty := toolResult[jobsResult](t, session, "remote_jobs", map[string]any{"target": "remote://prep@beta", "status": "timed_out"})
	if empty.Scope != "executor_connection" || empty.Target != "remote://prep@beta" || empty.Jobs == nil || len(empty.Jobs) != 0 {
		t.Fatalf("unexpected instance job list: %+v", empty)
	}
}

func TestJobListRejectsInvalidStatus(t *testing.T) {
	for _, s := range []jobSummary{{}, {Status: "unknown", PollError: "scheduler refresh unavailable"}} {
		s.Instance, s.Executor, s.JobID = "prep", "batch", "j-123"
		t.Run(s.Status, func(t *testing.T) {
			session := connectTools(t, &discovery{remotes: map[string]remoteConfig{"alpha": {}}, timeout: time.Second}, map[string]testHandler{
				"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
					return jobsResult{Scope: "remote_jobs", Jobs: []jobSummary{s}}, nil
				},
			})
			assertToolError(t, session, "remote_jobs", map[string]any{"target": "remote://alpha"}, "invalid job status")
		})
	}
}

func TestExecWaitForCompletion(t *testing.T) {
	var starts, polls atomic.Int32
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}}, timeout: time.Second,
		pollWait: 100 * time.Millisecond, defaultYield: time.Second, maxYield: time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			r := jobSnapshot{Instance: "prep", JobID: "j-123", Status: "running", Output: "first", NextCursor: "5"}
			switch method {
			case "exec.start":
				starts.Add(1)
				return r, nil
			case "exec.poll":
				var p pollParams
				if err := json.Unmarshal(params, &p); err != nil {
					return nil, err
				}
				if p.WaitFor != "completion" || p.Cursor != nil || p.WaitMS <= 0 {
					t.Errorf("unexpected poll params: %s", params)
				}
				if polls.Add(1) == 2 {
					r.Status, r.Output, r.NextCursor, r.OutputEOF = "exited", "firstlast", "9", true
				}
				return r, nil
			default:
				return nil, rpc.ErrMethodNotFound
			}
		},
	})
	args := map[string]any{"target": "remote://prep@alpha", "command": ":", "wait_for": "invalid"}
	assertToolError(t, session, "remote_exec", args, "wait_for")
	args["wait_for"], args["yield_time_ms"] = "completion", 0
	got := toolResult[jobSnapshot](t, session, "remote_exec", args)
	if got.Status != "running" || starts.Load() != 1 || polls.Load() != 0 {
		t.Fatalf("zero-yield exec = %+v, starts = %d, polls = %d", got, starts.Load(), polls.Load())
	}
	delete(args, "yield_time_ms")
	got = toolResult[jobSnapshot](t, session, "remote_exec", args)
	if got.Status != "exited" || got.Output != "firstlast" || !got.OutputEOF || polls.Load() != 2 {
		t.Fatalf("completion exec = %+v, polls = %d", got, polls.Load())
	}
}

func TestExecKeepsReceiptWhenPollingFails(t *testing.T) {
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}}, timeout: time.Second,
		pollWait: time.Second, defaultYield: time.Second, maxYield: time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			switch method {
			case "exec.start":
				checkParams(t, params, `{"instance":"prep","command":":"}`)
				return jobSnapshot{Instance: "prep", JobID: "j-123", Status: "running", NextCursor: "0"}, nil
			case "exec.poll":
				return nil, errors.New("private polling detail")
			}
			return nil, rpc.ErrMethodNotFound
		},
	})
	result := toolResult[jobSnapshot](t, session, "remote_exec", map[string]any{"target": "remote://prep@alpha", "command": ":"})
	if result.Job != "job://prep@alpha/j-123" || result.Status != "running" || result.NextCursor != "0" ||
		result.PollError == "" || strings.Contains(result.PollError, "private") {
		t.Fatalf("submission receipt lost or leaked internal details: %+v", result)
	}
}

func TestJobToolsPollErrors(t *testing.T) {
	const warning = "scheduler refresh unavailable"
	var stalePolls, laterPolls atomic.Int32
	session := connectTools(t, &discovery{
		remotes: map[string]remoteConfig{"alpha": {}}, timeout: time.Second,
		pollWait: 100 * time.Millisecond, defaultYield: time.Second, maxYield: time.Second,
	}, map[string]testHandler{
		"alpha": func(_ context.Context, method string, params json.RawMessage) (any, error) {
			if method == "exec.start" {
				return jobSnapshot{Instance: "prep", Executor: "batch", JobID: "start", Status: "queued", NextCursor: "0", PollError: warning}, nil
			}
			if method != "exec.poll" {
				return nil, rpc.ErrMethodNotFound
			}
			var p pollParams
			if err := json.Unmarshal(params, &p); err != nil {
				return nil, err
			}
			s := jobSnapshot{Instance: "prep", Executor: "batch", JobID: p.JobID, Status: "queued", NextCursor: "0"}
			switch p.JobID {
			case "stale":
				stalePolls.Add(1)
				s.PollError = warning
			case "later":
				if laterPolls.Add(1) > 1 {
					return nil, rpc.PublicError(warning)
				}
				s.Output, s.NextCursor = "log\n", "4"
			case "unknown":
				return nil, rpc.PublicError(warning)
			case "wrong-executor":
				s.Executor = "local"
			case "unconfirmed":
				s.Status, s.PollError = "", warning
			case "expired":
				s.Status, s.OutputEOF, s.OutputExpired, s.Truncated, s.NextCursor = "exited", true, true, true, "4"
			default:
				t.Errorf("unexpected poll request for %q", p.JobID)
			}
			return s, nil
		},
	})
	started := toolResult[jobSnapshot](t, session, "remote_exec", map[string]any{"target": "remote://prep@alpha", "command": ":"})
	if started.Status != "queued" || started.PollError != warning {
		t.Fatalf("unexpected submission warning: %+v", started)
	}
	for _, tc := range []struct{ id, output, cursor string }{{"stale", "", "0"}, {"later", "log\n", "4"}} {
		job := "job://prep@alpha/batch/" + tc.id
		polled := toolResult[jobSnapshot](t, session, "remote_poll", map[string]any{"job": job, "wait_for": "completion"})
		wantWarning := warning
		if tc.id == "later" {
			wantWarning = "alpha exec.poll: " + warning
		}
		if polled.Job != job || polled.Status != "queued" || polled.PollError != wantWarning || polled.Output != tc.output || polled.NextCursor != tc.cursor {
			t.Errorf("unexpected poll warning: %+v", polled)
		}
	}
	if stalePolls.Load() != 1 || laterPolls.Load() != 2 {
		t.Errorf("unexpected poll counts: stale=%d, later=%d", stalePolls.Load(), laterPolls.Load())
	}
	expired := toolResult[jobSnapshot](t, session, "remote_poll", map[string]any{"job": "job://prep@alpha/batch/expired"})
	if !expired.OutputExpired || !expired.OutputEOF || !expired.Truncated || expired.NextCursor != "4" {
		t.Fatalf("expired output metadata = %+v", expired)
	}
	assertToolError(t, session, "remote_poll", map[string]any{"job": "job://prep@alpha/batch/unknown"}, warning)
	assertToolError(t, session, "remote_poll", map[string]any{"job": "job://prep@alpha/batch/wrong-executor"}, "invalid job snapshot")
	assertToolError(t, session, "remote_poll", map[string]any{"job": "job://prep@alpha/batch/unconfirmed"}, "invalid job status")
}
