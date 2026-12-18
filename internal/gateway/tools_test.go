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
				return jobsResult{Jobs: []jobSnapshot{base}, NextCursor: "next"}, nil
			case "exec.cancel":
				checkParams(t, params, `{"instance":"prep","job_id":"j-123"}`)
				s := base
				s.CancelRequested = true
				return s, nil
			}
			return nil, rpc.ErrMethodNotFound
		},
	})
	started := toolResult[execResult](t, session, "remote_exec", map[string]any{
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
		"job://prep@Alpha/j-1", "job://prep@alpha/j-1/extra", "job://prep@alpha/x%2Fy", "job://prep@alpha/%00",
		"job://prep@alpha/..", "job://prep@alpha/j-1?q=x", "job://prep@alpha/j-1#frag",
	} {
		if _, _, err := parseJob(raw); err == nil {
			t.Errorf("accepted invalid job URI %q", raw)
		}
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
	result := toolResult[execResult](t, session, "remote_exec", map[string]any{"target": "remote://prep@alpha", "command": ":"})
	if result.Job != "job://prep@alpha/j-123" || result.Status != "running" || result.NextCursor != "0" ||
		result.PollError == "" || strings.Contains(result.PollError, "private") {
		t.Fatalf("submission receipt lost or leaked internal details: %+v", result)
	}
}
