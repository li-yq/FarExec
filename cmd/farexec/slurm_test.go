//go:build linux

package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"farexec/internal/jobs"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMCPSlurmExecution(t *testing.T) {
	if os.Getenv("FAREXEC_TEST_SLURM") != "1" {
		t.Skip("set FAREXEC_TEST_SLURM=1 on a Slurm test cluster with accounting and bwrap")
	}
	dir := t.TempDir()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	partition := os.Getenv("FAREXEC_TEST_SLURM_PARTITION")
	partitionArg := ""
	if partition != "" {
		partitionArg = fmt.Sprintf(", %q", "--partition="+partition)
	}
	executorConfig := filepath.Join(dir, "executor.toml")
	writeFile(t, filepath.Join(dir, "instructions.md"), "Slurm test cluster\n")
	writeFile(t, executorConfig, fmt.Sprintf(`[server]
instructions = "./instructions.md"
[instances]
metadata_storage = %q
workspace_storage = %q
share_workspaces = true
[isolation]
type = "bwrap"
[execution]
default = "local"
[executors.local]
type = "local"
[executors.cpu-batch]
type = "slurm"
sbatch_command = ["sbatch", "--time=1", "--cpus-per-task={cpus}"%s]
[executors.cpu-batch.resources]
cpus = { default = 1, min = 1, max = 2 }
[executors.held]
type = "slurm"
sbatch_command = ["sbatch", "--time=1", "--hold"%s]
[executors.recovery]
type = "slurm"
sbatch_command = ["/bin/sh", "-c", 'exec sbatch "$@" >/dev/null', "submit", "--time=1", "--hold"%s]
`, filepath.Join(dir, "instances"), filepath.Join(dir, "workspaces"), partitionArg, partitionArg, partitionArg))
	gatewayConfig := filepath.Join(dir, "config.toml")
	writeFile(t, gatewayConfig, fmt.Sprintf(`[remotes.dev]
transport = 'command'
command = [%q, "test-configured-executor", %q]
escape = "none"
`, binary, executorConfig))
	connect := func() localTestGateway {
		cmd := exec.Command(binary, "gateway", "--config", gatewayConfig)
		ctx, session := connectGateway(t, cmd)
		return localTestGateway{ctx: ctx, session: session}
	}
	first := connect()
	localResult[localInstanceResult](t, first, "remote_instance_create", map[string]any{
		"target": localRemote, "name": "run",
	})
	localToolError(t, first, "remote_exec", "timeout_ms", map[string]any{
		"target": localTarget, "executor": "cpu-batch", "command": "exit 77", "timeout_ms": 10,
	})
	localResult[localInstanceResult](t, first, "remote_instance_create", map[string]any{
		"target": localRemote, "name": "prep",
	})
	prep := localResult[localJobResult](t, first, "remote_exec", map[string]any{
		"target": "remote://prep@dev", "command": "printf shared > input",
		"wait_for": "completion",
	})
	if prep.Status != jobs.Exited || prep.ExitCode == nil || *prep.ExitCode != 0 {
		t.Fatalf("cannot prepare shared Slurm input: %+v", prep)
	}
	startLocalJob(t, first, "exit 0", nil)
	const logCommand = `test "$(cat /workspaces/prep/input)" = shared || exit 90
if (printf changed > /workspaces/prep/input) 2>/dev/null; then exit 91; fi
printf 'start\n'; head -c 70000 /dev/zero | tr '\000' x; printf '\nend\n' >&2; printf 'saved\n' > result.txt; exit 17`
	start := localResult[localJobResult](t, first, "remote_exec", map[string]any{
		"target": localTarget, "executor": "cpu-batch", "command": logCommand,
		"options": map[string]any{"cpus": 1}, "yield_time_ms": 0,
	})
	if start.JobID == "" || start.Job != "job://run@dev/cpu-batch/"+start.JobID || start.Status != jobs.Queued {
		t.Fatalf("unexpected Slurm receipt: %+v", start)
	}
	if page := localResult[localJobList](t, first, "remote_jobs", map[string]any{
		"target": localTarget, "limit": 1,
	}); len(page.Jobs) != 1 || page.Jobs[0].Job != start.Job || page.NextCursor == "" {
		t.Fatalf("unexpected mixed job list: %+v", page)
	}
	if err := first.session.Close(); err != nil {
		t.Fatal(err)
	}

	second := connect()
	finished := finishLocalJob(t, second, start.Job, start.NextCursor)
	if finished.Status != jobs.Exited || finished.ExitCode == nil || *finished.ExitCode != 17 ||
		finished.Output != "start\n"+strings.Repeat("x", 70000)+"\nend\n" {
		t.Fatalf("unexpected Slurm output, status %s, exit %v, bytes %d", finished.Status, finished.ExitCode, len(finished.Output))
	}
	if page := localResult[localJobList](t, second, "remote_jobs", map[string]any{
		"target": localTarget, "status": jobs.Exited,
	}); len(page.Jobs) != 1 || page.Jobs[0].Job != start.Job {
		t.Fatalf("unexpected resumed job list: %+v", page)
	}
	output := localResult[struct {
		Content string `json:"content"`
	}](t, second, "remote_read", map[string]any{
		"path": localTarget + "/workspace/result.txt",
	})
	if strings.TrimSpace(output.Content) != "saved" {
		t.Fatalf("unexpected Slurm workspace output: %+v", output)
	}

	held := localResult[localJobResult](t, second, "remote_exec", map[string]any{
		"target": localTarget, "executor": "held", "command": "exit 88", "yield_time_ms": 0,
	})
	t.Cleanup(func() {
		_, _ = second.session.CallTool(second.ctx, &mcp.CallToolParams{
			Name: "remote_cancel", Arguments: map[string]any{"job": held.Job},
		})
	})
	if ack := localResult[localJobResult](t, second, "remote_cancel", map[string]any{"job": held.Job}); !ack.CancelRequested {
		t.Fatalf("missing cancel acknowledgement: %+v", ack)
	}
	if final := finishLocalJob(t, second, held.Job, "0"); final.Status != jobs.Cancelled || final.Output != "" {
		t.Fatalf("unexpected held job result: %+v", final)
	}

	localToolError(t, second, "remote_exec", "submission is unconfirmed", map[string]any{
		"target": localTarget, "executor": "recovery", "command": "exit 89", "yield_time_ms": 0,
	})
	recovered := localResult[localJobList](t, second, "remote_jobs", map[string]any{
		"target": localTarget, "status": jobs.Queued,
	})
	if len(recovered.Jobs) != 1 || !strings.HasPrefix(recovered.Jobs[0].Job, "job://run@dev/recovery/") {
		t.Fatalf("expected a single recovered submission: %+v", recovered)
	}
	recoveredJob := recovered.Jobs[0].Job
	localResult[localJobResult](t, second, "remote_cancel", map[string]any{"job": recoveredJob})
	if final := finishLocalJob(t, second, recoveredJob, "0"); final.Status != jobs.Cancelled {
		t.Fatalf("unexpected recovered job result: %+v", final)
	}
}
