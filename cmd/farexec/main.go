package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"syscall"

	"farexec/internal/fileservice"
	"farexec/internal/gateway"
	"farexec/internal/instance"
)

const (
	mainUsage = "usage: farexec {gateway|server|rpc|exec|pull|push|wrapper|version} [ARGS...]"
	execUsage = "usage: farexec exec [--config PATH] INSTANCE [--workdir ABSOLUTE_DIR] -- PROGRAM [ARGS...]"
	pullUsage = "usage: farexec pull [--config PATH] --instance ID --base ABSOLUTE_DIR -- FILES..."
	pushUsage = "usage: farexec push [--config PATH] --instance ID --base ABSOLUTE_DIR [--overwrite]"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		var exit *exec.ExitError
		if len(os.Args) > 1 && errors.As(err, &exit) {
			switch os.Args[1] {
			case "exec", "pull", "push", "wrapper":
				if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
					os.Exit(128 + int(status.Signal()))
				}
				os.Exit(exit.ExitCode())
			}
		}
		fmt.Fprintln(os.Stderr, "farexec:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	var run func(context.Context, string) error
	var configName string
	if len(args) == 0 {
		return errors.New(mainUsage)
	}
	command, args := args[0], args[1:]
	switch command {
	case "version":
		if len(args) != 0 {
			return errors.New("usage: farexec version")
		}
		info, _ := debug.ReadBuildInfo()
		_, err := fmt.Fprintln(os.Stdout, versionString(info))
		return err
	case "wrapper":
		return runSSHWrapper(ctx, args)
	case "gateway":
		run, configName = gateway.Run, "config.toml"
	case "rpc":
		run = func(ctx context.Context, config string) error {
			return gateway.ServeExecutor(ctx, config, os.Stdin, os.Stdout)
		}
		configName = "executor.toml"
	case "server", "exec", "pull", "push":
		configName = "executor.toml"
	case "fs-helper":
		if len(args) != 0 {
			return errors.New("unexpected file helper arguments")
		}
		return fileservice.RunHelper(os.Stdin, os.Stdout)
	case "tar-helper":
		if len(args) == 0 || len(args) > 2 || (len(args) == 2 && args[1] != "--overwrite") {
			return errors.New("invalid tar helper arguments")
		}
		return instance.RunTarHelper(args[0], len(args) == 2)
	default:
		return errors.New(mainUsage)
	}

	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	config := flags.String("config", "", "path to the configuration TOML file")
	var name, base, listen string
	var token, tokenFile *string
	var overwrite, listenSet bool
	switch command {
	case "server":
		flags.Func("listen", "HTTP or Unix listen address", func(s string) error {
			if listenSet {
				return errors.New("listen must be specified exactly once")
			}
			listenSet = true
			listen = s
			return nil
		})
		flags.Func("token", "bearer token", func(s string) error { token = &s; return nil })
		flags.Func("token-file", "file containing bearer token", func(s string) error { tokenFile = &s; return nil })
	case "exec":
		flags.Usage = func() { fmt.Fprintln(flags.Output(), execUsage) }
	case "pull", "push":
		flags.StringVar(&name, "instance", "", "instance name")
		flags.StringVar(&base, "base", "", "absolute sandbox directory")
		if command == "pull" {
			flags.Usage = func() { fmt.Fprintln(flags.Output(), pullUsage) }
		} else {
			flags.BoolVar(&overwrite, "overwrite", false, "replace existing files")
			flags.Usage = func() { fmt.Fprintln(flags.Output(), pushUsage) }
		}
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	switch command {
	case "pull":
		boundary := len(args) - flags.NArg()
		if name == "" || base == "" || flags.NArg() == 0 || boundary == 0 || args[boundary-1] != "--" {
			return errors.New(pullUsage)
		}
	case "push":
		if name == "" || base == "" || flags.NArg() != 0 {
			return errors.New(pushUsage)
		}
	case "gateway", "rpc", "server":
		if flags.NArg() != 0 {
			return errors.New("unexpected positional arguments")
		}
	}
	if *config == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		*config = filepath.Join(home, ".config", "farexec", configName)
	}
	switch command {
	case "server":
		return gateway.ServeSocket(ctx, *config, listen, token, tokenFile)
	case "exec":
		return runExec(ctx, *config, flags.Args())
	case "pull", "push":
		return runTransfer(ctx, *config, name, base, flags.Args(), command == "push", overwrite)
	default:
		return run(ctx, *config)
	}
}

func runExec(ctx context.Context, config string, args []string) error {
	if len(args) < 3 {
		return errors.New(execUsage)
	}
	name, args := args[0], args[1:]
	var workdir string
	if args[0] == "--workdir" {
		if len(args) < 4 || args[1] == "" {
			return errors.New(execUsage)
		}
		workdir, args = args[1], args[2:]
	}
	if args[0] != "--" {
		return errors.New(execUsage)
	}
	store, err := instance.Open(config)
	if err != nil {
		return err
	}
	cmd, release, err := store.Command(name, workdir, args[1:])
	if err != nil {
		return err
	}
	defer release()
	return runSandbox(ctx, cmd)
}

func runTransfer(ctx context.Context, config, name, base string, files []string, push, overwrite bool) error {
	store, err := instance.Open(config)
	if err != nil {
		return err
	}
	var cmd *exec.Cmd
	var release func()
	if push {
		cmd, release, err = store.PushCommand(name, base, overwrite)
	} else {
		cmd, release, err = store.PullCommand(name, base, files)
	}
	if err != nil {
		return err
	}
	defer release()
	err = runSandbox(ctx, cmd)
	if errors.Is(err, syscall.E2BIG) {
		return errors.New("file list exceeds the system argument limit; split the list or transfer a directory")
	}
	return err
}

func runSandbox(ctx context.Context, cmd *exec.Cmd) error {
	// PR_SET_PDEATHSIG targets the calling OS thread; keep it pinned through Wait.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		if errors.Is(err, syscall.E2BIG) {
			return syscall.E2BIG
		}
		return errors.New("cannot start bwrap")
	}
	stop := context.AfterFunc(ctx, func() { _ = cmd.Process.Kill() })
	defer stop()
	return cmd.Wait()
}
