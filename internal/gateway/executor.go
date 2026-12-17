package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"unicode/utf8"

	"farexec/internal/fileservice"
	"farexec/internal/instance"
	"farexec/internal/local"
	"farexec/internal/rpc"
)

const maxInstructionsBytes = 64 << 10

type describeResult struct {
	Instructions *string `json:"instructions"`
}

// ServeExecutor serves requests using the executor's configuration.
func ServeExecutor(ctx context.Context, path string, in io.Reader, out io.Writer) error {
	var cfg struct {
		Server struct {
			Instructions string `toml:"instructions"`
		} `toml:"server"`
		Isolation map[string]any `toml:"isolation"`
		Execution map[string]any `toml:"execution"`
		Executors map[string]any `toml:"executors"`
	}
	if err := readConfig(path, &cfg); err != nil {
		return err
	}
	instructions := cfg.Server.Instructions
	if instructions == "" {
		return errors.New("server.instructions must name an instructions file")
	}
	if !filepath.IsAbs(instructions) {
		instructions = filepath.Join(filepath.Dir(path), instructions)
	}
	var store *instance.Store
	var manager *local.Manager
	var closeJobs func()
	if cfg.Isolation != nil || cfg.Execution != nil || cfg.Executors != nil {
		var err error
		store, err = instance.Open(path)
		if err != nil {
			return err
		}
		manager = local.New(store)
		closeJobs = sync.OnceFunc(manager.Close)
		defer closeJobs()
	}
	return rpc.ServeWithInputDone(ctx, in, out, func(ctx context.Context, method string, params json.RawMessage) (any, error) {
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
			result, err := store.Handle(method, params)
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
	}, closeJobs)
}

func readInstructions(path string) (describeResult, error) {
	file, err := os.Open(path)
	if err != nil {
		return describeResult{}, errors.New("cannot open executor instructions")
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxInstructionsBytes+1))
	if err != nil {
		return describeResult{}, errors.New("cannot read executor instructions")
	}
	if len(data) > maxInstructionsBytes || !utf8.Valid(data) {
		return describeResult{}, errors.New("executor instructions must be UTF-8 and at most 64 KiB")
	}
	instructions := string(data)
	return describeResult{Instructions: &instructions}, nil
}
