package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"farexec/internal/rpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Re-execute this test binary to exercise main and SDK stdio over real pipes.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "gateway", "server", "rpc", "exec", "pull", "push", "wrapper", "version", "fs-helper", "tar-helper":
			main()
			os.Exit(0)
		case "test-configured-executor":
			if len(os.Args) != 4 || os.Args[3] != "rpc" {
				panic("expected config and rpc command")
			}
			os.Args = []string{os.Args[0], "rpc", "--config", os.Args[2]}
			main()
			os.Exit(0)
		case "test-endpoint":
			testEndpoint(os.Args[2:])
			os.Exit(0)
		}
	}
	os.Exit(m.Run())
}

func testEndpoint(args []string) {
	mode, marker := args[0], args[1]
	if args[len(args)-1] != "rpc" {
		panic("expected appended rpc subcommand")
	}
	if err := os.WriteFile(marker, []byte(strconv.Itoa(os.Getpid())), 0600); err != nil {
		panic(err)
	}
	switch mode {
	case "executor":
		fmt.Fprintln(os.Stderr, strings.Repeat("private-stderr", 16<<10))
		os.Args = []string{os.Args[0], "rpc", "--config", args[2]}
		main()
	case "polluted":
		fmt.Fprintln(os.Stdout, "private-stdout")
	case "slow":
		var calls atomic.Int32
		second := make(chan struct{})
		if err := rpc.Serve(context.Background(), os.Stdin, os.Stdout, func(_ context.Context, method string, _ json.RawMessage) (any, error) {
			if method != "describe" {
				return nil, rpc.ErrMethodNotFound
			}
			n := calls.Add(1)
			switch n {
			case 1:
				<-second
			case 2:
				close(second)
			}
			return map[string]string{"instructions": fmt.Sprint(n)}, nil
		}); err != nil {
			panic(err)
		}
		// Force the gateway to terminate a child that stays alive after EOF.
		time.Sleep(time.Hour)
	default:
		panic("unexpected endpoint mode")
	}
}

type discoveredRemote struct {
	URI          string  `json:"uri"`
	Description  string  `json:"description"`
	Instructions *string `json:"instructions"`
	Error        string  `json:"error"`
}

func TestMCPDiscovery(t *testing.T) {
	dir := t.TempDir()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dir, "executor.pid")
	instructions := filepath.Join(dir, "usage.md")
	executor := filepath.Join(dir, "executor.toml")
	writeFile(t, executor, "[server]\ninstructions = './usage.md'\n[instances]\nmetadata_storage = '/private-executor-root'\n")
	writeFile(t, instructions, "First instructions\n")
	config := fmt.Sprintf(`[remotes.zeta]
transport = 'command'
command = [%q, "test-endpoint", "polluted", %q]
escape = "none"
description = "Polluted endpoint"
[remotes.beta]
transport = 'command'
command = [%q]
escape = "none"
description = "Unavailable endpoint"
[remotes.alpha]
transport = 'command'
command = [%q, "test-endpoint", "executor", %q, %q]
escape = "none"
description = "Healthy endpoint"
`, binary, filepath.Join(dir, "polluted.pid"), filepath.Join(dir, "private-command"), binary, marker, executor)
	defaultDir := filepath.Join(dir, ".config", "farexec")
	if err := os.MkdirAll(defaultDir, 0700); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(defaultDir, "config.toml"), config)
	cmd := exec.Command(binary, "gateway")
	cmd.Env = append(os.Environ(), "HOME="+dir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	ctx, session := connectGateway(t, cmd)
	tools, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("unexpected tool list: %+v, %v", tools, err)
	}
	var names []string
	for _, tool := range tools.Tools {
		names = append(names, tool.Name)
	}
	slices.Sort(names)
	want := []string{
		"remote_cancel", "remote_edit", "remote_exec", "remote_instance_archive", "remote_instance_create",
		"remote_instance_list", "remote_instance_update", "remote_jobs", "remote_list", "remote_poll",
		"remote_read", "remote_transfer", "remote_write",
	}
	if !slices.Equal(names, want) {
		t.Fatalf("unexpected tool list: %v", names)
	}
	offline := listRemotes(t, ctx, session, nil)
	if len(offline) != 3 || offline[0].URI != "remote://alpha" || offline[1].URI != "remote://beta" || offline[2].URI != "remote://zeta" {
		t.Fatalf("unexpected offline list: %+v", offline)
	}
	if offline[0].Description != "Healthy endpoint" || offline[0].Instructions != nil || offline[0].Error != "" {
		t.Fatalf("unexpected offline entry: %+v", offline[0])
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("offline discovery started the executor: %v", err)
	}
	first := describeRemote(t, ctx, session, "remote://alpha")
	if first.Description != "Healthy endpoint" || first.Error != "" || first.Instructions == nil || *first.Instructions != "First instructions\n" {
		t.Fatalf("unexpected describe result: %+v", first)
	}
	pid := readPID(t, marker)
	writeFile(t, instructions, "")
	second := describeRemote(t, ctx, session, "remote://alpha")
	if second.Error != "" || second.Instructions == nil || *second.Instructions != "" || readPID(t, marker) != pid {
		t.Fatalf("expected fresh instructions on the original connection: %+v", second)
	}
	if err := os.Remove(instructions); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct{ alias, description, errorText string }{
		{"alpha", "Healthy endpoint", "executor instructions"},
		{"beta", "Unavailable endpoint", "could not start"},
		{"zeta", "Polluted endpoint", "stdout"},
	} {
		remote := describeRemote(t, ctx, session, "remote://"+test.alias)
		if remote.Description != test.description || remote.Instructions != nil || !strings.Contains(remote.Error, test.errorText) {
			t.Errorf("expected local fallback for %s: %+v", test.alias, remote)
		}
	}
	for _, target := range []string{"", "remote://Alpha", "remote://same@alpha", "file:///tmp", "remote://unknown"} {
		result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "remote_list", Arguments: map[string]string{"target": target}})
		if err != nil || !result.IsError {
			t.Errorf("expected an MCP tool error for %q: %+v, %v", target, result, err)
		}
	}
	assertReaped(t, session, pid)
	logs := stderr.String()
	for _, want := range []string{"component=gateway", "method=describe", "component=executor", "cannot open executor instructions", strings.Repeat("private-stderr", 16<<10)} {
		if !strings.Contains(logs, want) {
			t.Errorf("gateway stderr is missing %q", want)
		}
	}
}

func TestMCPDescribeTimeout(t *testing.T) {
	dir := t.TempDir()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(dir, "slow.pid")
	config := filepath.Join(dir, "gateway.toml")
	writeFile(t, config, fmt.Sprintf(`[rpc]
request_timeout_ms = 300
[remotes.slow]
transport = 'command'
command = [%q, "test-endpoint", "slow", %q]
escape = "none"
description = "Slow endpoint"
`, binary, marker))
	ctx, session := connectGateway(t, exec.Command(binary, "gateway", "--config", config))
	first := describeRemote(t, ctx, session, "remote://slow")
	if first.Description != "Slow endpoint" || first.Instructions != nil || !strings.Contains(first.Error, "timed out") {
		t.Fatalf("expected timeout with local fallback: %+v", first)
	}
	pid := readPID(t, marker)
	second := describeRemote(t, ctx, session, "remote://slow")
	if second.Error != "" || second.Instructions == nil || *second.Instructions != "2" || readPID(t, marker) != pid {
		t.Fatalf("expected one request per call on a shared connection: %+v", second)
	}
	assertReaped(t, session, pid)
}

func TestExecutorRPC(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, ".config", "farexec")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, "executor.toml"), "[server]\ninstructions = 'instructions.md'\n")
	writeFile(t, filepath.Join(dir, "instructions.md"), "Executor help")
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "rpc")
	cmd.Env = append(os.Environ(), "HOME="+home)
	cmd.Dir = home
	cmd.Stdin = strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"describe","params":{}}
{"jsonrpc":"2.0","id":2,"method":"other","params":{}}
`)
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	type response struct {
		ID     int
		Result struct{ Instructions string }
		Error  struct{ Code int }
	}
	responses := make(map[int]response)
	for _, line := range strings.Split(strings.TrimSuffix(string(out), "\n"), "\n") {
		var reply response
		if err := json.Unmarshal([]byte(line), &reply); err != nil {
			t.Fatalf("non-RPC stdout %q: %v", line, err)
		}
		responses[reply.ID] = reply
	}
	if len(responses) != 2 || responses[1].Result.Instructions != "Executor help" || responses[2].Error.Code != -32601 {
		t.Fatalf("unexpected executor replies: %s", out)
	}
}

func TestFileHelperRejectsHostInvocation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "new.txt")
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), binary, "fs-helper")
	cmd.Dir = filepath.Dir(path)
	cmd.Stdin = strings.NewReader(fmt.Sprintf(`{"method":"fs.write","params":{"instance":"run","path":%q,"content":"unsafe"}}`, path))
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "file helper requires its sandbox mount") {
		t.Fatalf("unexpected host invocation result: %q (%v)", out, err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("helper touched host path: %v", err)
	}
}

func TestTarHelperRejectsHostInvocation(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), binary, "tar-helper", ".")
	if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "tar helper requires its sandbox mount") {
		t.Fatalf("unexpected host tar-helper result: %q (%v)", out, err)
	}
}

func TestTransferCLIValidation(t *testing.T) {
	ctx := t.Context()
	for _, args := range [][]string{
		{"pull"},
		{"pull", "--base", "/workspace", "--", "file.txt"},
		{"pull", "--instance", "run", "--", "file.txt"},
		{"pull", "--instance", "run", "--base", "/workspace", "file.txt"},
		{"pull", "--instance", "run", "--base", "/workspace", "--"},
		{"push"},
		{"push", "--base", "/workspace"},
		{"push", "--instance", "run"},
		{"push", "--instance", "run", "--base", "/workspace", "unexpected"},
		{"push", "--instance", "run", "--base", "/workspace", "--", "unexpected"},
		{"tar-helper"},
		{"tar-helper", ".", "--bad"},
		{"tar-helper", ".", "--overwrite", "extra"},
	} {
		if err := run(ctx, args); err == nil {
			t.Errorf("run(%q) unexpectedly succeeded", args)
		}
	}
}

func connectGateway(t *testing.T, cmd *exec.Cmd) (context.Context, *mcp.ClientSession) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	t.Cleanup(cancel)
	if cmd.Stderr == nil {
		cmd.Stderr = os.Stderr
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "farexec-test", Version: "0.1.0"}, nil)
	session, err := client.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return ctx, session
}

func listRemotes(t *testing.T, ctx context.Context, session *mcp.ClientSession, args map[string]string) []discoveredRemote {
	t.Helper()
	result, err := session.CallTool(ctx, &mcp.CallToolParams{Name: "remote_list", Arguments: args})
	if err != nil || result.IsError {
		t.Fatalf("remote_list failed: %+v, %v", result, err)
	}
	data, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "private-") {
		t.Fatalf("private data in tool result: %s", data)
	}
	var output struct {
		Structured struct{ Remotes []discoveredRemote } `json:"structuredContent"`
	}
	if err := json.Unmarshal(data, &output); err != nil {
		t.Fatal(err)
	}
	return output.Structured.Remotes
}

func describeRemote(t *testing.T, ctx context.Context, session *mcp.ClientSession, uri string) discoveredRemote {
	t.Helper()
	remotes := listRemotes(t, ctx, session, map[string]string{"target": uri})
	if len(remotes) != 1 || remotes[0].URI != uri {
		t.Fatalf("unexpected result for %s: %+v", uri, remotes)
	}
	return remotes[0]
}

func writeFile(t *testing.T, path, contents string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}

func readPID(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	pid, err := strconv.Atoi(string(data))
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

func assertReaped(t *testing.T, session *mcp.ClientSession, pid int) {
	t.Helper()
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Errorf("executor process %d was not reaped: %v", pid, err)
	}
}
