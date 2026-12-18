package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
)

const wrapperUsage = "usage: farexec wrapper [--config PATH]"

func runSSHWrapper(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("wrapper", flag.ContinueOnError)
	flags.Usage = func() { fmt.Fprintln(flags.Output(), wrapperUsage) }
	config := flags.String("config", "", "path to the executor configuration TOML file")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return errors.New(wrapperUsage)
	}

	words, ok := splitSSHCommand(os.Getenv("SSH_ORIGINAL_COMMAND"))
	if !ok || len(words) < 2 || words[0] != "farexec" || !allowedSSHCommand(words[1], words[2:]) {
		return errors.New("permission denied: unexpected FarExec SSH command")
	}
	argv := []string{words[1]}
	if *config != "" && words[1] != "version" {
		argv = append(argv, "--config", *config)
	}
	return run(ctx, append(argv, words[2:]...))
}

// Accept Gateway transport commands and manual version queries. Configuration
// options come from the forced command. Pull members after -- are literal filenames.
func allowedSSHCommand(command string, args []string) bool {
	if command == "rpc" || command == "version" {
		return len(args) == 0
	}
	if len(args) < 4 || args[0] != "--instance" || args[2] != "--base" {
		return false
	}
	tail := args[4:]
	switch command {
	case "pull":
		return len(tail) >= 2 && tail[0] == "--"
	case "push":
		return len(tail) == 0 || (len(tail) == 1 && tail[0] == "--overwrite")
	default:
		return false
	}
}

// Decode single-quoted arguments emitted by transport.Command and bare words
// such as "farexec rpc". Quoted parts can contain any non-NUL byte. Outside
// quotes, only ASCII word characters and the escaped single quote are accepted.
func splitSSHCommand(raw string) ([]string, bool) {
	if strings.ContainsRune(raw, 0) {
		return nil, false
	}
	var args []string
	for raw = strings.TrimLeft(raw, " \t"); raw != ""; raw = strings.TrimLeft(raw, " \t") {
		var word strings.Builder
		for len(raw) > 0 && raw[0] != ' ' && raw[0] != '\t' {
			switch {
			case raw[0] == '\'':
				literal, rest, closed := strings.Cut(raw[1:], "'")
				if !closed {
					return nil, false
				}
				word.WriteString(literal)
				raw = rest
			case strings.HasPrefix(raw, `\'`):
				word.WriteByte('\'')
				raw = raw[2:]
			case bareSSHByte(raw[0]):
				word.WriteByte(raw[0])
				raw = raw[1:]
			default:
				return nil, false
			}
		}
		args = append(args, word.String())
	}
	return args, true
}

func bareSSHByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
		strings.IndexByte("_./-@:+%=,", c) >= 0
}
