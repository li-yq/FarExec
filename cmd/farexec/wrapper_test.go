package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"farexec/internal/transport"
)

// Emulate SSH's argument concatenation and the forced command on the server.
const emulatedSSHWrapper = `binary=$1
config=$2
shift 2
SSH_ORIGINAL_COMMAND="$*" exec "$binary" wrapper --config "$config"
`

func TestSSHWrapperGatewayArguments(t *testing.T) {
	for _, args := range [][]string{
		{"rpc"},
		{"version"},
		{"pull", "--instance", "run", "--base", "/work space/'data'", "--", "--config", "quoted '\" name\n.txt", "文件"},
		{"push", "--instance", "run", "--base", "/work space", "--overwrite"},
	} {
		cmd, err := transport.Command([]string{"ssh", "alpha", "farexec"}, "posix", args...)
		if err != nil {
			t.Fatal(err)
		}
		words, ok := splitSSHCommand(strings.Join(cmd.Args[2:], " "))
		if !ok || !slices.Equal(words, append([]string{"farexec"}, args...)) || !allowedSSHCommand(words[1], words[2:]) {
			t.Fatalf("wrapper decoded %q from %q", words, cmd.Args)
		}
	}
	words, ok := splitSSHCommand("  farexec\trpc  ")
	if !ok || !slices.Equal(words, []string{"farexec", "rpc"}) {
		t.Fatalf("unquoted RPC decoded as %q", words)
	}
}

func TestSSHWrapperRejectsUnexpectedCommands(t *testing.T) {
	if _, ok := splitSSHCommand("farexec 'rpc\x00'"); ok {
		t.Fatal("SSH command parser accepted a NUL byte")
	}
	for _, original := range []string{
		"", "farexec 'rpc", "farexec rpc\n", "farexec rpc; echo test",
		"other rpc", "farexec exec", "farexec gateway", "farexec wrapper", "farexec fs-helper",
		"farexec version --config=other.toml", "farexec rpc --config=other.toml", "farexec pull --instance run --base /work --config other.toml -- file",
		"farexec pull --instance run --base /work --", "farexec push --instance run --base /work -config=other.toml",
	} {
		t.Setenv("SSH_ORIGINAL_COMMAND", original)
		if err := run(t.Context(), []string{"wrapper", "--config", "missing.toml"}); err == nil || !strings.Contains(err.Error(), "permission denied") {
			t.Fatalf("wrapper(%q) = %v, want permission denied", original, err)
		}
	}
}

func TestMCPWithSSHWrapper(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("POSIX shell unavailable")
	}
	dir := t.TempDir()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	executorConfig := filepath.Join(dir, "executor.toml")
	writeFile(t, executorConfig, "[server]\ninstructions = './instructions.md'\n")
	writeFile(t, filepath.Join(dir, "instructions.md"), "SSH wrapper instructions\n")

	launcher := filepath.Join(dir, "ssh.sh")
	writeFile(t, launcher, emulatedSSHWrapper)
	gatewayConfig := filepath.Join(dir, "config.toml")
	writeFile(t, gatewayConfig, fmt.Sprintf(`[remotes.alpha]
transport = 'command'
command = [%q, %q, %q, %q, "farexec"]
escape = "posix"
`, sh, launcher, binary, executorConfig))
	ctx, session := connectGateway(t, exec.Command(binary, "gateway", "--config", gatewayConfig))
	remote := describeRemote(t, ctx, session, "remote://alpha")
	if remote.Error != "" || remote.Instructions == nil || *remote.Instructions != "SSH wrapper instructions\n" {
		t.Fatalf("describe via forced command: %+v", remote)
	}
}
