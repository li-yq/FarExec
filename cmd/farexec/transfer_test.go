//go:build linux

package main

import (
	"bytes"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const (
	transferSource = "remote://run@alpha"
	transferTarget = "remote://run@beta"
)

type transferSnapshot struct {
	Job              string `json:"job"`
	Status           string `json:"status"`
	BytesTransferred int64  `json:"bytes_transferred"`
	Stage            string `json:"stage"`
	Error            string `json:"error"`
	Partial          bool   `json:"partial"`
	CancelRequested  bool   `json:"cancel_requested"`
}

type transferJobList struct {
	Jobs       []transferSnapshot `json:"jobs"`
	NextCursor string             `json:"next_cursor"`
	Scope      string             `json:"scope"`
}

func TestMCPTransfer(t *testing.T) {
	gateway, _, alpha, beta, localRoot := transferConfigFixture(t, false)
	const source = transferSource + "/workspace/source%20%23"
	const target = transferTarget + "/workspace/target%20%25"
	const tricky = "quotes' \" $ # %2F\n.txt"
	sourceDir := filepath.Join(alpha, "source #")
	targetDir := filepath.Join(beta, "target %")
	for _, dir := range []string{filepath.Join(sourceDir, "tree", "nested"), targetDir} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	binary := bytes.Repeat([]byte{0x00, 0xff, 0x0d, 0x0a, 0x80}, 110_000)
	files := map[string][]byte{
		"-leading":             []byte("new contents"),
		"*.csv":                []byte("literal glob"),
		tricky:                 []byte("literal quotes and newline"),
		"tree/nested/data.bin": binary,
	}
	for name, data := range files {
		writeFile(t, filepath.Join(sourceDir, name), string(data))
	}
	writeFile(t, filepath.Join(sourceDir, "decoy.csv"), "must not match the literal glob")
	writeFile(t, filepath.Join(targetDir, "-leading"), "old contents")
	writeFile(t, filepath.Join(targetDir, "unrelated"), "keep me")

	collision := execTransfer(t, gateway, source, target, []string{"-leading"}, false, "failed")
	assertTransferFile(t, targetDir, "-leading", []byte("old contents"))
	copied := execTransfer(t, gateway, source, target, []string{"-leading", "*.csv", tricky, "tree"}, true, "succeeded")
	if copied.BytesTransferred <= int64(len(binary)) {
		t.Fatalf("expected tar headers as well as payload bytes: %+v", copied)
	}
	for name, data := range files {
		assertTransferFile(t, targetDir, name, data)
	}
	assertTransferFile(t, targetDir, "unrelated", []byte("keep me"))
	assertTransferAbsent(t, filepath.Join(targetDir, "decoy.csv"))
	assertTransferAbsent(t, filepath.Join(alpha, "target %"))

	download := filepath.Join(localRoot, "download # %")
	fileBase := (&url.URL{Scheme: "file", Path: download}).String()
	execTransfer(t, gateway, target+"/tree", fileBase, []string{"."}, false, "succeeded")
	assertTransferFile(t, download, "nested/data.bin", binary)
	execTransfer(t, gateway, fileBase, transferSource+"/workspace/upload", []string{"."}, false, "succeeded")
	assertTransferFile(t, alpha, "upload/nested/data.bin", binary)

	outside := t.TempDir()
	writeFile(t, filepath.Join(outside, "secret.txt"), "host-secret")
	escapeLink := filepath.Join(localRoot, "escape-link")
	if err := os.Symlink(outside, escapeLink); err != nil {
		t.Fatal(err)
	}
	localRootURI := (&url.URL{Scheme: "file", Path: localRoot}).String()
	escapeBaseURI := (&url.URL{Scheme: "file", Path: escapeLink}).String()
	localToolError(t, gateway, "remote_transfer", "regular files and directories", map[string]any{
		"source_base": localRootURI, "target_base": transferSource + "/workspace/escape-out", "files": []string{"escape-link"},
	})
	localToolError(t, gateway, "remote_transfer", "links or mounts", map[string]any{
		"source_base": localRootURI, "target_base": transferSource + "/workspace/escape-out", "files": []string{"escape-link/secret.txt"},
	})
	localToolError(t, gateway, "remote_transfer", "links or mounts", map[string]any{
		"source_base": escapeBaseURI, "target_base": transferSource + "/workspace/escape-out", "files": []string{"secret.txt"},
	})
	localToolError(t, gateway, "remote_transfer", "links or mounts", map[string]any{
		"source_base": transferSource + "/workspace", "target_base": escapeBaseURI, "files": []string{"source #"},
	})
	assertTransferAbsent(t, filepath.Join(alpha, "escape-out"))
	assertTransferAbsent(t, filepath.Join(outside, "source #"))

	missing := execTransfer(t, gateway, source, target, []string{"missing"}, false, "failed")
	assertTransferAbsent(t, filepath.Join(targetDir, "missing"))
	archiveTransferInstance(t, gateway, transferSource)
	execTransfer(t, gateway, source, target+"/archived-export", []string{"-leading"}, false, "succeeded")
	assertTransferFile(t, targetDir, "archived-export/-leading", files["-leading"])
	archiveTransferInstance(t, gateway, transferTarget)
	rejected := execTransfer(t, gateway, source, target+"/archived-import", []string{"-leading"}, false, "failed")
	assertTransferAbsent(t, filepath.Join(targetDir, "archived-import", "-leading"))

	query := map[string]any{"status": "failed", "limit": 1}
	remaining := map[string]transferSnapshot{collision.Job: collision, missing.Job: missing, rejected.Job: rejected}
	for len(remaining) != 0 {
		page := localResult[transferJobList](t, gateway, "remote_jobs", query)
		if page.Scope != "gateway_transfers" || len(page.Jobs) != 1 || (page.NextCursor != "") != (len(remaining) > 1) {
			t.Fatalf("unexpected transfer list page: %+v", page)
		}
		listed := page.Jobs[0]
		if want, ok := remaining[listed.Job]; !ok || listed != want {
			t.Fatalf("unexpected listed transfer: %+v, remaining: %v", listed, remaining)
		}
		delete(remaining, listed.Job)
		query["cursor"] = page.NextCursor
	}
}

func TestMCPTransferPollAndCancel(t *testing.T) {
	gateway, configPath, _, _, _ := transferConfigFixture(t, true)
	// Ordinary jobs share the MCP tools with transfers and keep their executor scope.
	ordinary := localResult[localJobResult](t, gateway, "remote_exec", map[string]any{
		"target": transferTarget, "command": "printf ready", "yield_time_ms": 0,
	})
	ordinary = finishLocalJob(t, gateway, ordinary.Job, ordinary.NextCursor)
	if ordinary.Status != "exited" || ordinary.ExitCode == nil || *ordinary.ExitCode != 0 || ordinary.Output != "ready" {
		t.Fatalf("unexpected executor job: %+v", ordinary)
	}
	job := startTransfer(t, gateway, transferSource+"/workspace", transferTarget+"/workspace", []string{"."}, false)
	if job.Status != "running" {
		t.Fatalf("blocked transfer did not start: %+v", job)
	}
	started := time.Now()
	waited := pollTransfer(t, gateway, job.Job, 40)
	if elapsed := time.Since(started); elapsed < 30*time.Millisecond || elapsed > 3*time.Second ||
		waited.Status != "running" || waited.CancelRequested || waited.BytesTransferred != 0 {
		t.Fatalf("poll with a 40 ms budget took %v: %+v", elapsed, waited)
	}
	listed := localResult[transferJobList](t, gateway, "remote_jobs", map[string]any{})
	if listed.Scope != "gateway_transfers" || listed.NextCursor != "" || len(listed.Jobs) != 1 ||
		listed.Jobs[0].Job != job.Job || listed.Jobs[0].Status != "running" {
		t.Fatalf("unexpected gateway jobs: %+v", listed)
	}
	executor := localResult[struct {
		localJobList
		Target string `json:"target"`
		Scope  string `json:"scope"`
	}](t, gateway, "remote_jobs", map[string]any{"target": transferTarget})
	if executor.Target != transferTarget || executor.Scope != "executor_connection" || len(executor.Jobs) != 1 {
		t.Fatalf("unexpected executor jobs: %+v", executor)
	}
	listedJob := executor.Jobs[0]
	if listedJob.Job != ordinary.Job || listedJob.JobID != ordinary.JobID || listedJob.Instance != "run" ||
		listedJob.Executor != "local" || listedJob.Status != "exited" || listedJob.ExitCode == nil || *listedJob.ExitCode != 0 ||
		listedJob.Output != "" || listedJob.NextCursor != "" || listedJob.OutputEOF {
		t.Fatalf("unexpected executor job summary: %+v", listedJob)
	}
	cancel := localResult[transferSnapshot](t, gateway, "remote_cancel", map[string]any{"job": job.Job})
	if cancel.Job != job.Job || !cancel.CancelRequested {
		t.Fatalf("unexpected cancel acknowledgement: %+v", cancel)
	}
	terminal := finishTransfer(t, gateway, cancel, "cancelled")
	if !terminal.CancelRequested || !terminal.Partial || terminal.BytesTransferred != 0 {
		t.Fatalf("unexpected cancelled transfer: %+v", terminal)
	}

	if err := gateway.session.Close(); err != nil {
		t.Fatal(err)
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx2, session2 := connectGateway(t, exec.Command(binary, "gateway", "--config", configPath))
	gateway2 := localTestGateway{ctx: ctx2, session: session2}
	localToolError(t, gateway2, "remote_poll", "unavailable", map[string]any{"job": terminal.Job, "yield_time_ms": 0})
	localToolError(t, gateway2, "remote_cancel", "unavailable", map[string]any{"job": terminal.Job})
}

func transferConfigFixture(t *testing.T, blockPull bool) (localTestGateway, string, string, string, string) {
	t.Helper()
	if os.Getenv("FAREXEC_TEST_BWRAP") != "1" {
		t.Skip("set FAREXEC_TEST_BWRAP=1 to run the bwrap integration tests")
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	launcher := filepath.Join(dir, "ssh.sh")
	if !blockPull {
		writeFile(t, launcher, emulatedSSHWrapper)
	}
	localRoot := filepath.Join(dir, "local root")
	if err := os.Mkdir(localRoot, 0700); err != nil {
		t.Fatal(err)
	}
	var config strings.Builder
	fmt.Fprintf(&config, "[transfer]\nlocal_roots = [%q]\n", localRoot)
	for _, alias := range []string{"alpha", "beta"} {
		home := filepath.Join(dir, alias)
		configDir := filepath.Join(home, ".config", "farexec")
		if err := os.MkdirAll(configDir, 0700); err != nil {
			t.Fatal(err)
		}
		writeFile(t, filepath.Join(configDir, "instructions.md"), "Transfer integration test\n")
		executorConfig := filepath.Join(configDir, "executor.toml")
		writeFile(t, executorConfig, fmt.Sprintf(`[server]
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
		if !blockPull {
			fmt.Fprintf(&config, `[remotes.%s]
transport = "command"
escape = "posix"
command = ["/bin/sh", %q, %q, %q, "farexec"]
`, alias, launcher, binary, executorConfig)
			continue
		}
		fmt.Fprintf(&config, "[remotes.%s]\ntransport = \"command\"\nescape = \"none\"\n", alias)
		if alias == "alpha" {
			fifo := filepath.Join(home, "pull-gate")
			if err := unix.Mkfifo(fifo, 0600); err != nil {
				t.Fatal(err)
			}
			// The shell waits at the FIFO without spawning another process.
			fmt.Fprintf(&config, `command = ["env", %q, "/bin/sh", "-c", 'if [ "$2" = pull ]; then IFS= read -r line < "$0"; fi; exec "$@"', %q, %q]
`, "HOME="+home, fifo, binary)
		} else {
			fmt.Fprintf(&config, "command = [\"env\", %q, %q]\n", "HOME="+home, binary)
		}
	}
	configPath := filepath.Join(dir, "gateway.toml")
	writeFile(t, configPath, config.String())
	ctx, session := connectGateway(t, exec.Command(binary, "gateway", "--config", configPath))
	gateway := localTestGateway{ctx: ctx, session: session}
	for _, alias := range []string{"alpha", "beta"} {
		created := localResult[localInstanceResult](t, gateway, "remote_instance_create", map[string]any{
			"target": "remote://" + alias, "name": "run",
		})
		if created.URI != "remote://run@"+alias {
			t.Fatalf("unexpected transfer instance: %+v", created)
		}
	}
	return gateway, configPath, filepath.Join(dir, "alpha", "instances", "run", "workspace"), filepath.Join(dir, "beta", "instances", "run", "workspace"), localRoot
}

func startTransfer(t *testing.T, gateway localTestGateway, source, target string, files []string, overwrite bool) transferSnapshot {
	t.Helper()
	args := map[string]any{"source_base": source, "target_base": target, "files": files, "yield_time_ms": 0}
	if overwrite {
		args["overwrite"] = true
	}
	job := localResult[transferSnapshot](t, gateway, "remote_transfer", args)
	ref, ok := strings.CutPrefix(job.Job, "transfer://")
	host, id, slash := strings.Cut(ref, "/")
	if !ok || !slash || host == "" || id == "" || strings.Contains(id, "/") {
		t.Fatalf("invalid transfer reference: %+v", job)
	}
	return job
}

func pollTransfer(t *testing.T, gateway localTestGateway, job string, yieldMS int) transferSnapshot {
	t.Helper()
	result := localResult[transferSnapshot](t, gateway, "remote_poll", map[string]any{
		"job": job, "yield_time_ms": yieldMS, "wait_for": "completion",
	})
	if result.Job != job {
		t.Fatalf("poll for %s returned %+v", job, result)
	}
	return result
}

func finishTransfer(t *testing.T, gateway localTestGateway, result transferSnapshot, status string) transferSnapshot {
	t.Helper()
	for result.Status == "running" && gateway.ctx.Err() == nil {
		next := pollTransfer(t, gateway, result.Job, 500)
		if next.BytesTransferred < result.BytesTransferred {
			t.Fatalf("transfer bytes decreased: previous=%+v current=%+v", result, next)
		}
		result = next
	}
	if result.Status != status || (status == "failed" && (result.Stage == "" || result.Error == "")) ||
		(status == "succeeded" && (result.Error != "" || result.BytesTransferred <= 0 || result.Partial || result.CancelRequested)) {
		t.Fatalf("transfer finished as %+v, want status %s (context: %v)", result, status, gateway.ctx.Err())
	}
	return result
}

func execTransfer(t *testing.T, gateway localTestGateway, source, target string, files []string, overwrite bool, status string) transferSnapshot {
	t.Helper()
	return finishTransfer(t, gateway, startTransfer(t, gateway, source, target, files, overwrite), status)
}

func archiveTransferInstance(t *testing.T, gateway localTestGateway, target string) {
	t.Helper()
	archived := localResult[localInstanceResult](t, gateway, "remote_instance_archive", map[string]any{"target": target})
	if archived.URI != target || !archived.Archived {
		t.Fatalf("unexpected archive result: %+v", archived)
	}
}

func assertTransferFile(t *testing.T, dir, name string, want []byte) {
	t.Helper()
	path := filepath.Join(dir, name)
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s contents differ: got %d bytes, want %d", path, len(got), len(want))
	}
}

func assertTransferAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected %s to be absent, stat error: %v", path, err)
	}
}
