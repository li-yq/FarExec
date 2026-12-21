package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"farexec/internal/transport"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func socketServerProcess(t *testing.T, binary, config, address string, flags ...string) (string, func()) {
	t.Helper()
	args := append([]string{"server", "--config", config, "--listen", address}, flags...)
	cmd := exec.CommandContext(t.Context(), binary, args...)
	logs, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan string, 1)
	logsDone := make(chan struct{})
	go func() {
		defer close(logsDone)
		scanner := bufio.NewScanner(logs)
		if scanner.Scan() {
			ready <- scanner.Text()
		} else {
			ready <- ""
		}
		for scanner.Scan() {
			t.Log(scanner.Text())
		}
	}()
	var stopped bool
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		_ = cmd.Process.Signal(syscall.SIGTERM)
		done := make(chan error, 1)
		go func() { done <- cmd.Wait() }()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(8 * time.Second):
			_ = cmd.Process.Kill()
			<-done
			t.Error("socket server did not shut down")
		}
		<-logsDone
	}
	t.Cleanup(stop)
	select {
	case line := <-ready:
		if !strings.Contains(line, "executor listening") {
			t.Fatalf("socket server did not start: %s", line)
		}
		if strings.HasPrefix(address, "http://") {
			_, addr, _ := strings.Cut(line, "address=")
			addr, _, _ = strings.Cut(addr, " ")
			address = "http://" + addr
		}
	case <-time.After(8 * time.Second):
		t.Fatal("socket server startup timed out")
	}
	return address, stop
}

func TestMCPSocketTransport(t *testing.T) {
	if os.Getenv("FAREXEC_TEST_BWRAP") != "1" {
		t.Skip("set FAREXEC_TEST_BWRAP=1 to run sandbox integration")
	}
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp("", "fx")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	writeFile(t, filepath.Join(dir, "instructions"), "Socket test")
	writeFile(t, filepath.Join(dir, "token"), "test-credential\n")
	makeConfig := func(name string) string {
		config := filepath.Join(dir, name+".toml")
		writeFile(t, config, fmt.Sprintf(`[server]
instructions = "./instructions"
[instances]
metadata_storage = %q
[isolation]
type = "bwrap"
[execution]
default = "local"
[executors.local]
type = "local"
`, filepath.Join(dir, name)))
		return config
	}
	tcp, stopTCP := socketServerProcess(t, binary, makeConfig("tcp"), "http://127.0.0.1:0", "--token-file", filepath.Join(dir, "token"))
	socketPath := filepath.Join(dir, "fx.sock")
	unix, stopUnix := socketServerProcess(t, binary, makeConfig("unix"), "unix://"+socketPath)
	info, err := os.Stat(socketPath)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("unix socket mode: %v %v", info, err)
	}
	commandConfig := makeConfig("command")
	launcher := filepath.Join(dir, "launch")
	if err := os.WriteFile(launcher, []byte("#!/bin/sh\nbinary=$1\nconfig=$2\nmode=$3\nshift 3\nexec \"$binary\" \"$mode\" --config \"$config\" \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	local := filepath.Join(dir, "local")
	if err := os.Mkdir(local, 0700); err != nil {
		t.Fatal(err)
	}
	gatewayConfig := filepath.Join(dir, "gateway.toml")
	writeFile(t, gatewayConfig, fmt.Sprintf(`[remotes.tcp]
transport = "socket"
url = %q
token_file = "./token"
[remotes.unix]
transport = "socket"
url = %q
[remotes.command]
transport = 'command'
command = [%q, %q, %q]
escape = "none"
[transfer]
local_roots = [%q]
`, tcp, unix, launcher, binary, commandConfig, local))
	connect := func() localTestGateway {
		ctx, session := connectGateway(t, exec.Command(binary, "gateway", "--config", gatewayConfig))
		return localTestGateway{ctx: ctx, session: session}
	}
	first := connect()
	for _, name := range []string{"tcp", "unix", "command"} {
		localResult[localInstanceResult](t, first, "remote_instance_create", map[string]any{"target": "remote://" + name, "name": "run"})
	}
	start := func(g localTestGateway, cmd string) localJobResult {
		return localResult[localJobResult](t, g, "remote_exec", map[string]any{
			"target": "remote://run@tcp", "command": cmd, "yield_time_ms": 1000,
		})
	}
	job := start(first, "printf shared; exec sleep 60")
	if err := first.session.Close(); err != nil {
		t.Fatal(err)
	}
	second := connect()
	list := localResult[localJobList](t, second, "remote_jobs", map[string]any{"target": "remote://run@tcp"})
	if len(list.Jobs) != 1 || list.Jobs[0].Job != job.Job || list.Jobs[0].Status != "running" {
		t.Fatalf("job did not survive gateway disconnect: %+v", list)
	}
	cancel := localResult[localJobResult](t, second, "remote_cancel", map[string]any{"job": job.Job})
	if !cancel.CancelRequested {
		t.Fatalf("cross-gateway cancel: %+v", cancel)
	}

	// Verify every additional endpoint combination in both directions.
	payload := bytes.Repeat([]byte{0, 1, 0xff, '\n'}, 1<<18)
	const name = "-binary # payload"
	if err := os.WriteFile(filepath.Join(local, name), payload, 0600); err != nil {
		t.Fatal(err)
	}
	roots := map[string]string{"local": local}
	bases := map[string]string{"local": (&url.URL{Scheme: "file", Path: local}).String()}
	for _, alias := range []string{"tcp", "unix", "command"} {
		roots[alias] = filepath.Join(dir, alias, "run", "workspace")
		bases[alias] = "remote://run@" + alias + "/workspace"
		if err := os.WriteFile(filepath.Join(roots[alias], name), payload, 0600); err != nil {
			t.Fatal(err)
		}
	}
	pairs := [][2]string{{"tcp", "unix"}, {"unix", "tcp"}, {"tcp", "command"}, {"command", "tcp"}, {"tcp", "local"}, {"local", "tcp"}}
	for i, pair := range pairs {
		sub := "copied-" + strconv.Itoa(i)
		result := startTransfer(t, second, bases[pair[0]], bases[pair[1]]+"/"+sub, []string{name}, false)
		finishTransfer(t, second, result, "succeeded")
		data, err := os.ReadFile(filepath.Join(roots[pair[1]], sub, name))
		if err != nil || !bytes.Equal(data, payload) {
			t.Fatalf("%v: read %d bytes, %v", pair, len(data), err)
		}
	}
	target := bases["unix"] + "/copied-0"
	finishTransfer(t, second, startTransfer(t, second, bases["tcp"], target, []string{name}, false), "failed")
	finishTransfer(t, second, startTransfer(t, second, bases["tcp"], target, []string{name}, true), "succeeded")
	result := startTransfer(t, second, bases["tcp"], bases["unix"]+"/partial", []string{name, "missing"}, false)
	if failure := finishTransfer(t, second, result, "failed"); !failure.Partial {
		t.Fatalf("late pull error lost partial flag: %+v", failure)
	}

	active := start(second, "printf still-running; exec sleep 60")
	if active.Status != "running" {
		t.Fatalf("expected active job: %+v", active)
	}
	stopTCP()
	// An archive through a separate stdio Executor can only succeed after the
	// stopped server's local process has released its activity lock.
	archiveCtx, archive := connectGateway(t, exec.Command(binary, "gateway", "--config", func() string {
		path := filepath.Join(dir, "archive.toml")
		writeFile(t, path, fmt.Sprintf("[remotes.tcp]\ntransport = 'command'\ncommand = [%q,%q,%q]\nescape = 'none'\n", launcher, binary, filepath.Join(dir, "tcp.toml")))
		return path
	}()))
	localResult[localInstanceResult](t, localTestGateway{ctx: archiveCtx, session: archive}, "remote_instance_archive", map[string]any{"target": "remote://run@tcp"})
	testPushLock(t, second, unix, roots["unix"])
	stopUnix()
	if _, err := os.Lstat(socketPath); !os.IsNotExist(err) {
		t.Fatalf("socket not removed: %v", err)
	}
}

func TestMCPSocketSlurm(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	t.Setenv("FAREXEC_SOCKET_SLURM_FIXTURE", dir)
	t.Setenv("SBATCH_CLUSTERS", "")
	t.Setenv("SLURM_CLUSTERS", "")
	for name, script := range map[string]string{
		"sbatch": `for arg do
  case "$arg" in
    --comment=*) printf '%s' "${arg#--comment=}" > "$FAREXEC_SOCKET_SLURM_FIXTURE/comment";;
  esac
done
echo '821;alpha'`,
		"squeue": `echo called >> "$FAREXEC_SOCKET_SLURM_FIXTURE/queries"
printf '821|RUNNING|%s|Unknown|Unknown\n' "$(cat "$FAREXEC_SOCKET_SLURM_FIXTURE/comment")"`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!/bin/sh\n"+script+"\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	writeFile(t, filepath.Join(dir, "instructions"), "Socket Slurm test")
	config := filepath.Join(dir, "executor.toml")
	writeFile(t, config, fmt.Sprintf(`[server]
instructions = "./instructions"
[instances]
metadata_storage = %q
[isolation]
type = "bwrap"
[execution]
default = "batch"
[executors.batch]
type = "slurm"
sbatch_command = ["sbatch"]
`, filepath.Join(dir, "instances")))
	connect := func(url string) localTestGateway {
		path := filepath.Join(t.TempDir(), "gateway.toml")
		writeFile(t, path, fmt.Sprintf("[remotes.alpha]\ntransport = 'socket'\nurl = %q\n", url))
		ctx, session := connectGateway(t, exec.Command(binary, "gateway", "--config", path))
		return localTestGateway{ctx: ctx, session: session}
	}
	address, stop := socketServerProcess(t, binary, config, "http://127.0.0.1:0")
	a, b := connect(address), connect(address)
	localResult[localInstanceResult](t, a, "remote_instance_create", map[string]any{"target": "remote://alpha", "name": "run"})
	job := localResult[localJobResult](t, a, "remote_exec", map[string]any{
		"target": "remote://run@alpha", "command": "true", "yield_time_ms": 0,
	})
	assertRunning := func(g localTestGateway) {
		t.Helper()
		result := localResult[localJobList](t, g, "remote_jobs", map[string]any{"target": "remote://run@alpha"})
		if len(result.Jobs) != 1 || result.Jobs[0].Job != job.Job || result.Jobs[0].Status != "running" {
			t.Fatalf("shared Slurm job: %+v", result)
		}
	}
	assertRunning(a)
	assertRunning(b)
	queries, err := os.ReadFile(filepath.Join(dir, "queries"))
	if err != nil || strings.Count(string(queries), "called") != 1 {
		t.Fatalf("expected one shared refresh: %q %v", queries, err)
	}
	stop()
	address, stop = socketServerProcess(t, binary, config, "http://127.0.0.1:0")
	defer stop()
	assertRunning(connect(address))
}

func TestServerCLIValidation(t *testing.T) {
	for _, test := range []struct {
		args []string
		want string
	}{
		{[]string{"server"}, "socket address"},
		{[]string{"server", "--listen", "http://127.0.0.1:0", "--listen", "http://127.0.0.1:0"}, "exactly once"},
		{[]string{"server", "--listen", "http://127.0.0.1:0", "--token", "hidden", "--token-file", "unused"}, "mutually exclusive"},
		{[]string{"server", "--listen", "http://127.0.0.1:0", "--token="}, "token must contain"},
	} {
		err := run(t.Context(), test.args)
		if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), "hidden") {
			t.Fatalf("expected %q, got %v", test.want, err)
		}
	}
}

func testPushLock(t *testing.T, gateway localTestGateway, raw, root string) {
	t.Helper()
	address, err := transport.ParseAddress(raw, false)
	if err != nil {
		t.Fatal(err)
	}
	socket := transport.NewSocket(address, "")
	defer socket.Close()
	ctx, cancel := context.WithCancel(gateway.ctx)
	defer cancel()
	reader, writer := io.Pipe()
	defer writer.Close()
	params := url.Values{"instance": {"run"}, "base": {"/workspace/incoming"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, address.Origin+"/push?"+params.Encode(), reader)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		resp, err := socket.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		done <- err
	}()
	// Keep the body open while tar waits on stdin.
	if _, err := writer.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(root, "incoming")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("upload did not acquire target")
		}
		time.Sleep(10 * time.Millisecond)
	}
	archive := map[string]any{"target": "remote://run@unix"}
	localToolError(t, gateway, "remote_instance_archive", "busy", archive)
	localResult[localFileChange](t, gateway, "remote_write", map[string]any{"path": "remote://run@unix/workspace/independent", "content": "written during upload"})
	cancel()
	_ = writer.CloseWithError(context.Canceled)
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled upload returned a response")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("upload request did not cancel")
	}
	deadline = time.Now().Add(3 * time.Second)
	for {
		result, err := gateway.session.CallTool(gateway.ctx, &mcp.CallToolParams{Name: "remote_instance_archive", Arguments: archive})
		if err == nil && !result.IsError {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("archive after canceled upload: %+v %v", result, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
