package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"farexec/internal/gateway"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "farexec:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	var run func(context.Context, string) error
	var configName string
	if len(args) == 0 {
		return errors.New("usage: farexec {gateway|rpc} [--config PATH]")
	}
	switch args[0] {
	case "gateway":
		run, configName = gateway.Run, "config.toml"
	case "rpc":
		run = func(ctx context.Context, config string) error {
			return gateway.ServeExecutor(ctx, config, os.Stdin, os.Stdout)
		}
		configName = "executor.toml"
	default:
		return errors.New("usage: farexec {gateway|rpc} [--config PATH]")
	}

	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	config := flags.String("config", "", "path to the configuration TOML file")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	if *config == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		*config = filepath.Join(home, ".config", "farexec", configName)
	}
	return run(ctx, *config)
}
