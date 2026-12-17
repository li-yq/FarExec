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
	"syscall"

	"farexec/internal/fileservice"
	"farexec/internal/gateway"
	"farexec/internal/instance"
)

const execUsage = "usage: farexec exec [--config PATH] INSTANCE [--workdir ABSOLUTE_DIR] -- PROGRAM [ARGS...]"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		var exit *exec.ExitError
		if len(os.Args) > 1 && os.Args[1] == "exec" && errors.As(err, &exit) {
			if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() {
				os.Exit(128 + int(status.Signal()))
			}
			os.Exit(exit.ExitCode())
		}
		fmt.Fprintln(os.Stderr, "farexec:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	var run func(context.Context, string) error
	var configName string
	if len(args) == 0 {
		return errors.New("usage: farexec {gateway|rpc|exec} [--config PATH]")
	}
	switch args[0] {
	case "gateway":
		run, configName = gateway.Run, "config.toml"
	case "rpc":
		run = func(ctx context.Context, config string) error {
			return gateway.ServeExecutor(ctx, config, os.Stdin, os.Stdout)
		}
		configName = "executor.toml"
	case "exec":
		configName = "executor.toml"
	case "fs-helper":
		if len(args) != 1 {
			return errors.New("unexpected file helper arguments")
		}
		return fileservice.RunHelper(os.Stdin, os.Stdout)
	default:
		return errors.New("usage: farexec {gateway|rpc|exec} [--config PATH]")
	}

	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	config := flags.String("config", "", "path to the configuration TOML file")
	if args[0] == "exec" {
		flags.Usage = func() { fmt.Fprintln(flags.Output(), execUsage) }
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if args[0] != "exec" && flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	if *config == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		*config = filepath.Join(home, ".config", "farexec", configName)
	}
	if args[0] == "exec" {
		return runExec(ctx, *config, flags.Args())
	}
	return run(ctx, *config)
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
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return errors.New("cannot start bwrap")
	}
	stop := context.AfterFunc(ctx, func() { _ = cmd.Process.Kill() })
	defer stop()
	return cmd.Wait()
}
