//go:build linux

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	localRemote = "remote://dev"
	localTarget = "remote://run@dev"
)

type localInstanceResult struct {
	URI         string `json:"uri"`
	Name        string `json:"name"`
	Description string `json:"description"`
	Workdir     string `json:"workdir"`
	Archived    bool   `json:"archived"`
}

type localInstanceList struct {
	Instances []localInstanceResult `json:"instances"`
}

type localJobResult struct {
	Job             string `json:"job"`
	JobID           string `json:"job_id"`
	Instance        string `json:"instance"`
	Executor        string `json:"executor"`
	Status          string `json:"status"`
	ExitCode        *int   `json:"exit_code"`
	Output          string `json:"output"`
	NextCursor      string `json:"next_cursor"`
	OutputEOF       bool   `json:"output_eof"`
	CancelRequested bool   `json:"cancel_requested"`
}

type localJobList struct {
	Jobs       []localJobResult `json:"jobs"`
	NextCursor string           `json:"next_cursor"`
}

func TestMCPLocalShortJobReturnsCompleteOutput(t *testing.T) {
	connect, _ := localGatewayFixture(t)
	gateway := connect()
	localResult[localInstanceResult](t, gateway, "remote_instance_create", map[string]any{
		"target": localRemote, "name": "run",
	})
	for _, tc := range []struct {
		command, output string
		code            int
	}{
		{"printf hello", "hello", 0},
		{"printf error >&2; exit 7", "error", 7},
		{":", "", 0},
	} {
		got := localResult[localJobResult](t, gateway, "remote_exec", map[string]any{
			"target": localTarget, "command": tc.command, "yield_time_ms": 1000,
		})
		if got.Status != "exited" || !got.OutputEOF || got.Output != tc.output || got.ExitCode == nil || *got.ExitCode != tc.code {
			t.Errorf("remote_exec(%q) returned %+v", tc.command, got)
		}
	}
}

func TestMCPLocalExecution(t *testing.T) {
	connect, hostFile := localGatewayFixture(t)
	gateway := connect()
	remote := describeRemote(t, gateway.ctx, gateway.session, localRemote)
	if remote.Error != "" || remote.Instructions == nil || *remote.Instructions != "Local bwrap test\n" {
		t.Fatalf("unexpected executor instructions: %+v", remote)
	}
	created := localResult[localInstanceResult](t, gateway, "remote_instance_create", map[string]any{
		"target": localRemote, "name": "run", "description": "initial",
	})
	if want := (localInstanceResult{URI: localTarget, Name: "run", Description: "initial", Workdir: "/workspace"}); created != want {
		t.Fatalf("create = %+v, want %+v", created, want)
	}
	updated := localResult[localInstanceResult](t, gateway, "remote_instance_update", map[string]any{
		"target": localTarget, "description": "updated",
	})
	created.Description = "updated"
	if updated != created {
		t.Fatalf("update = %+v, want %+v", updated, created)
	}
	listed := localResult[localInstanceList](t, gateway, "remote_instance_list", map[string]any{"target": localRemote})
	if len(listed.Instances) != 1 || listed.Instances[0] != updated {
		t.Fatalf("list = %+v, want [%+v]", listed, updated)
	}
	localToolError(t, gateway, "remote_exec", "unknown executor", map[string]any{
		"target": localTarget, "command": ":", "executor": "missing", "yield_time_ms": 0,
	})

	command := fmt.Sprintf(`set -e
test "$(pwd)" = /workspace
test -z "${FAREXEC_TEST_HOST_SECRET+x}"
test ! -e '%s'
case ":${PATH-}:" in *:/farexec-test-host-path:*) exit 98;; esac
mkdir state
printf 'workspace\n' >state/value
printf 'temp\n' >/tmp/farexec-state
printf 'stdout\n'
printf 'stderr\n' >&2
exit 17`, strings.ReplaceAll(hostFile, "'", "'\"'\"'"))
	first := startLocalJob(t, gateway, command, nil)
	finished := finishLocalJob(t, gateway, first.Job, first.NextCursor)
	if finished.Status != "exited" || finished.ExitCode == nil || *finished.ExitCode != 17 || finished.NextCursor == first.NextCursor ||
		(finished.Output != "stdout\nstderr\n" && finished.Output != "stderr\nstdout\n") {
		t.Fatalf("unexpected terminal result: %+v", finished)
	}
	empty := gateway.poll(t, first.Job, finished.NextCursor, "output", 0)
	if empty.Output != "" || !empty.OutputEOF || empty.NextCursor != finished.NextCursor {
		t.Fatalf("poll at end of log: %+v", empty)
	}

	second := startLocalJob(t, gateway, `set -e
test "$(pwd)" = /workspace/state
test ! -e /tmp/farexec-state
cat value`, map[string]any{"workdir": "/workspace/state", "executor": "local"})
	finished = finishLocalJob(t, gateway, second.Job, second.NextCursor)
	if finished.Status != "exited" || finished.ExitCode == nil || *finished.ExitCode != 0 || finished.Output != "workspace\n" {
		t.Fatalf("workspace persistence or temporary isolation failed: %+v", finished)
	}

	query := map[string]any{"target": localTarget, "status": "exited", "limit": 1}
	page := localResult[localJobList](t, gateway, "remote_jobs", query)
	if len(page.Jobs) != 1 || page.NextCursor == "" {
		t.Fatalf("first job page: %+v", page)
	}
	query["cursor"] = page.NextCursor
	last := localResult[localJobList](t, gateway, "remote_jobs", query)
	if len(last.Jobs) != 1 || last.NextCursor != "" {
		t.Fatalf("last job page: %+v", last)
	}
	a, b := page.Jobs[0].Job, last.Jobs[0].Job
	if first.Job == second.Job || !((a == first.Job && b == second.Job) || (a == second.Job && b == first.Job)) {
		t.Fatalf("job pages returned %q and %q, want %q and %q", a, b, first.Job, second.Job)
	}
}

func TestMCPLocalTimeoutAndYield(t *testing.T) {
	connect, _ := localGatewayFixture(t)
	gateway := connect()
	localResult[localInstanceResult](t, gateway, "remote_instance_create", map[string]any{"target": localRemote, "name": "run"})

	sleeper := startLocalJob(t, gateway, "exec sleep 60", map[string]any{"timeout_ms": 200})
	expired := finishLocalJob(t, gateway, sleeper.Job, sleeper.NextCursor)
	if expired.Status != "timed_out" || expired.CancelRequested || expired.Output != "" {
		t.Fatalf("unexpected result after runtime timeout: %+v", expired)
	}

	initial := localResult[localJobResult](t, gateway, "remote_exec", map[string]any{
		"target": localTarget, "command": "printf 'yielded\\n'", "yield_time_ms": 2000,
	})
	if initial.Job == "" || initial.NextCursor == "" {
		t.Fatalf("remote_exec did not return a job and output cursor: %+v", initial)
	}
	finished := finishLocalJob(t, gateway, initial.Job, initial.NextCursor)
	if finished.Status != "exited" || finished.ExitCode == nil || *finished.ExitCode != 0 || initial.Output+finished.Output != "yielded\n" {
		t.Fatalf("unexpected output or exit status with a nonzero yield: initial=%+v final=%+v", initial, finished)
	}
}

func TestMCPLocalCancellationAndArchive(t *testing.T) {
	connect, _ := localGatewayFixture(t)
	owner, peer := connect(), connect()
	localResult[localInstanceResult](t, owner, "remote_instance_create", map[string]any{"target": localRemote, "name": "run"})
	ready := startSleepingJob(t, owner)
	job := ready.Job
	waited := owner.poll(t, job, ready.NextCursor, "completion", 20)
	if waited.Status != "running" || waited.Output != "" || waited.OutputEOF || waited.NextCursor != ready.NextCursor {
		t.Fatalf("job changed when the wait budget expired: %+v", waited)
	}
	query := map[string]any{"target": localRemote, "status": "running"}
	visible := localResult[localJobList](t, owner, "remote_jobs", query)
	if len(visible.Jobs) != 1 || visible.Jobs[0].Job != job {
		t.Fatalf("owner job list: %+v", visible)
	}
	if hidden := localResult[localJobList](t, peer, "remote_jobs", query); len(hidden.Jobs) != 0 {
		t.Fatalf("peer saw another connection's job: %+v", hidden)
	}
	archive := map[string]any{"target": localTarget}
	localToolError(t, peer, "remote_instance_archive", "busy", archive)
	stillRunning := owner.poll(t, job, ready.NextCursor, "output", 0)
	if stillRunning.Status != "running" || stillRunning.CancelRequested {
		t.Fatalf("archive attempt affected the active job: %+v", stillRunning)
	}

	jobArgs := map[string]any{"job": job}
	cancel := localResult[localJobResult](t, owner, "remote_cancel", jobArgs)
	if !cancel.CancelRequested || cancel.Job != job {
		t.Fatalf("cancel acknowledgement: %+v", cancel)
	}
	terminal := finishLocalJob(t, owner, job, ready.NextCursor)
	if terminal.Status != "cancelled" || !terminal.CancelRequested || terminal.Output != "" {
		t.Fatalf("cancelled job: %+v", terminal)
	}

	abandoned := startSleepingJob(t, owner)
	localToolError(t, peer, "remote_instance_archive", "busy", archive)
	if err := owner.session.Close(); err != nil {
		t.Fatal(err)
	}
	reconnected := connect()
	fresh := startLocalJob(t, reconnected, ":", nil)
	for _, oldJob := range []string{job, abandoned.Job} {
		if fresh.Job == oldJob {
			t.Fatalf("reconnected gateway reused old job URI %q", oldJob)
		}
		localToolError(t, reconnected, "remote_poll", "unavailable", map[string]any{"job": oldJob, "yield_time_ms": 0})
	}
	if result := finishLocalJob(t, reconnected, fresh.Job, fresh.NextCursor); result.Status != "exited" || result.ExitCode == nil || *result.ExitCode != 0 {
		t.Fatalf("new job after reconnect: %+v", result)
	}

	archived := localResult[localInstanceResult](t, peer, "remote_instance_archive", archive)
	if !archived.Archived || archived.URI != localTarget {
		t.Fatalf("archive result: %+v", archived)
	}
	if active := localResult[localInstanceList](t, peer, "remote_instance_list", map[string]any{"target": localRemote}); len(active.Instances) != 0 {
		t.Fatalf("active list contains archived instance: %+v", active)
	}
	if list := localResult[localInstanceList](t, peer, "remote_instance_list", map[string]any{"target": localRemote, "archived": true}); len(list.Instances) != 1 || list.Instances[0] != archived {
		t.Fatalf("archived instances: %+v, want [%+v]", list, archived)
	}
}

type localTestGateway struct {
	ctx     context.Context
	session *mcp.ClientSession
}

func localGatewayFixture(t *testing.T) (func() localTestGateway, string) {
	t.Helper()
	if os.Getenv("FAREXEC_TEST_BWRAP") != "1" {
		t.Skip("set FAREXEC_TEST_BWRAP=1 to run the bwrap integration tests")
	}
	home := t.TempDir()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	configDir := filepath.Join(home, ".config", "farexec")
	if err := os.MkdirAll(configDir, 0700); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(configDir, "config.toml"), fmt.Sprintf(`[remotes.dev]
transport = "command"
command = [%q]
escape = "none"
`, binary))
	writeFile(t, filepath.Join(configDir, "instructions.md"), "Local bwrap test\n")
	writeFile(t, filepath.Join(configDir, "executor.toml"), fmt.Sprintf(`[server]
instructions = "./instructions.md"
[instances]
metadata_storage = %q
workspace_mount = "/workspace"
[isolation]
type = "bwrap"
[execution]
default = "local"
[executors.local]
type = "local"
`, filepath.Join(home, "instances")))
	hostFile := filepath.Join(home, "host-only")
	writeFile(t, hostFile, "host-only fixture")
	return func() localTestGateway {
		cmd := exec.Command(binary, "gateway")
		cmd.Dir = home
		cmd.Env = append(os.Environ(), "HOME="+home, "FAREXEC_TEST_HOST_SECRET=host-only", "PATH="+os.Getenv("PATH")+":/farexec-test-host-path")
		ctx, session := connectGateway(t, cmd)
		return localTestGateway{ctx: ctx, session: session}
	}, hostFile
}

func (gateway localTestGateway) call(t *testing.T, name string, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	result, err := gateway.session.CallTool(gateway.ctx, &mcp.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return result
}

func localResult[T any](t *testing.T, gateway localTestGateway, name string, args map[string]any) T {
	t.Helper()
	result := gateway.call(t, name, args)
	data, err := json.Marshal(result.StructuredContent)
	if err != nil || result.IsError || result.StructuredContent == nil {
		t.Fatalf("%s: unexpected tool result %+v (%v)", name, result, err)
	}
	var out T
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("%s: invalid result %s: %v", name, data, err)
	}
	return out
}

func localToolError(t *testing.T, gateway localTestGateway, name, message string, args map[string]any) {
	t.Helper()
	result := gateway.call(t, name, args)
	var messages []string
	for _, item := range result.Content {
		if content, ok := item.(*mcp.TextContent); ok {
			messages = append(messages, content.Text)
		}
	}
	if !result.IsError || !strings.Contains(strings.Join(messages, "\n"), message) {
		t.Fatalf("%s: expected tool error containing %q, got %q (isError=%t)", name, message, messages, result.IsError)
	}
}

func startLocalJob(t *testing.T, gateway localTestGateway, command string, options map[string]any) localJobResult {
	t.Helper()
	args := map[string]any{"target": localTarget, "command": command, "yield_time_ms": 0}
	for key, value := range options {
		args[key] = value
	}
	job := localResult[localJobResult](t, gateway, "remote_exec", args)
	if job.Instance != "run" || job.Executor != "local" || job.JobID == "" || job.Job != "job://run@dev/local/"+job.JobID || job.NextCursor != "0" || job.Output != "" || job.OutputEOF {
		t.Fatalf("unexpected job start: %+v", job)
	}
	return job
}

func startSleepingJob(t *testing.T, gateway localTestGateway) localJobResult {
	t.Helper()
	job := startLocalJob(t, gateway, "printf 'ready\\n'; exec sleep 60", nil)
	ready := gateway.poll(t, job.Job, job.NextCursor, "output", 4000)
	if ready.Status != "running" || ready.Output != "ready\n" || ready.OutputEOF {
		t.Fatalf("job did not reach its wait: %+v", ready)
	}
	return ready
}

func (gateway localTestGateway) poll(t *testing.T, job, cursor, waitFor string, yieldMS int) localJobResult {
	t.Helper()
	result := localResult[localJobResult](t, gateway, "remote_poll", map[string]any{
		"job": job, "cursor": cursor, "wait_for": waitFor, "yield_time_ms": yieldMS,
	})
	if result.Job != job || result.NextCursor == "" {
		t.Fatalf("invalid poll for %s: %+v", job, result)
	}
	return result
}

func finishLocalJob(t *testing.T, gateway localTestGateway, job, cursor string) localJobResult {
	t.Helper()
	var output strings.Builder
	for gateway.ctx.Err() == nil {
		result := gateway.poll(t, job, cursor, "completion", 500)
		output.WriteString(result.Output)
		if result.Status != "running" && result.OutputEOF {
			result.Output = output.String()
			return result
		}
		cursor = result.NextCursor
	}
	t.Fatalf("waiting for %s: %v", job, gateway.ctx.Err())
	return localJobResult{}
}
