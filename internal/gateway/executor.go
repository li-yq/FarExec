package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"unicode/utf8"

	"farexec/internal/fileservice"
	"farexec/internal/instance"
	"farexec/internal/jobs"
	"farexec/internal/local"
	"farexec/internal/rpc"
	"farexec/internal/slurm"
)

const maxInstructionsBytes = 64 << 10

type describeResult struct {
	Instructions *string `json:"instructions"`
}

type executor struct {
	store     *instance.Store
	handle    func(context.Context, string, json.RawMessage) (any, error)
	close     func()
	inputDone func()
}

// ServeExecutor owns the backend resources for one stdio connection.
func ServeExecutor(ctx context.Context, path string, in io.Reader, out io.Writer) error {
	e, err := newExecutor(path, false)
	if err != nil {
		return err
	}
	defer e.close()
	return rpc.ServeWithInputDone(ctx, in, out, e.handle, e.inputDone)
}

func newExecutor(path string, shared bool) (*executor, error) {
	var cfg struct {
		Server struct {
			Instructions string `toml:"instructions"`
		} `toml:"server"`
		Isolation map[string]any `toml:"isolation"`
		Execution map[string]any `toml:"execution"`
		Executors map[string]any `toml:"executors"`
	}
	if err := readConfig(path, &cfg); err != nil {
		return nil, err
	}
	instructions := cfg.Server.Instructions
	if instructions == "" {
		return nil, errors.New("server.instructions must name an instructions file")
	}
	if !filepath.IsAbs(instructions) {
		instructions = filepath.Join(filepath.Dir(path), instructions)
	}
	var store *instance.Store
	var manager *jobs.Manager
	closeJobs := func() {}
	inputDone := func() {}
	if cfg.Isolation != nil || cfg.Execution != nil || cfg.Executors != nil {
		loaded, execution, err := instance.OpenWithExecution(path)
		if err != nil {
			return nil, err
		}
		store = loaded
		backends := make(map[string]jobs.Backend, len(execution.Executors))
		var closeBackends, closeLocal []func()
		persistent := false
		for name, config := range execution.Executors {
			switch config.Type {
			case "local":
				backend := local.New(store)
				backends[name] = backend
				closeBackends = append(closeBackends, backend.Close)
				closeLocal = append(closeLocal, backend.Close)
			case "slurm":
				backend, err := slurm.New(store, name, config, path)
				if err != nil {
					for _, closeBackend := range closeBackends {
						closeBackend()
					}
					return nil, err
				}
				backends[name] = backend
				closeBackends = append(closeBackends, backend.Close)
				persistent = true
			}
		}
		manager = jobs.NewManager(execution.Default, backends, persistent)
		inputDone = sync.OnceFunc(func() { closeConcurrently(closeLocal) })
		closeJobs = sync.OnceFunc(func() { closeConcurrently(closeBackends) })
		if shared {
			manager.ShareAcrossConnections()
		}
	}
	handle := func(ctx context.Context, method string, params json.RawMessage) (any, error) {
		switch method {
		case "describe":
			if len(params) != 0 {
				var object map[string]json.RawMessage
				if err := json.Unmarshal(params, &object); err != nil || object == nil || len(object) != 0 {
					return nil, rpc.PublicError("describe params must be an empty object")
				}
			}
			return readInstructions(instructions)
		case "instance.create", "instance.list", "instance.update", "instance.archive":
			if store == nil {
				return nil, rpc.ErrMethodNotFound
			}
			result, err := store.HandleWithArchiveCheck(method, params, slurm.ArchiveCheck(ctx, store))
			if err != nil {
				return nil, rpc.PublicError(err.Error())
			}
			return result, nil
		case "fs.read", "fs.write", "fs.edit":
			if store == nil {
				return nil, rpc.ErrMethodNotFound
			}
			return fileservice.Handle(ctx, store, method, params)
		case "exec.start", "exec.poll", "exec.cancel", "exec.list":
			if manager == nil {
				return nil, rpc.ErrMethodNotFound
			}
			return manager.Handle(ctx, method, params)
		default:
			return nil, rpc.ErrMethodNotFound
		}
	}
	return &executor{store: store, close: closeJobs, inputDone: inputDone, handle: func(ctx context.Context, method string, params json.RawMessage) (any, error) {
		result, err := handle(ctx, method, params)
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Warn("RPC request failed", "component", "executor", "method", method, "error", err)
		}
		return result, err
	}}, nil
}

func closeConcurrently(closers []func()) {
	var active sync.WaitGroup
	for _, closeBackend := range closers {
		active.Go(closeBackend)
	}
	active.Wait()
}

func readInstructions(path string) (describeResult, error) {
	file, err := os.Open(path)
	if err != nil {
		return describeResult{}, rpc.PublicError("cannot open executor instructions")
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxInstructionsBytes+1))
	if err != nil {
		return describeResult{}, rpc.PublicError("cannot read executor instructions")
	}
	if len(data) > maxInstructionsBytes || !utf8.Valid(data) {
		return describeResult{}, rpc.PublicError("executor instructions must be UTF-8 and at most 64 KiB")
	}
	instructions := string(data)
	return describeResult{Instructions: &instructions}, nil
}
