package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"unicode/utf8"

	"farexec/internal/rpc"
)

const maxInstructionsBytes = 64 << 10

type describeResult struct {
	Instructions *string `json:"instructions"`
}

// ServeExecutor serves discovery requests using the executor's configuration.
func ServeExecutor(ctx context.Context, path string, in io.Reader, out io.Writer) error {
	var cfg struct {
		Server struct {
			Instructions string `toml:"instructions"`
		} `toml:"server"`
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
	return rpc.Serve(ctx, in, out, func(_ context.Context, method string, params json.RawMessage) (any, error) {
		if method != "describe" {
			return nil, rpc.ErrMethodNotFound
		}
		if len(params) != 0 {
			var object map[string]json.RawMessage
			if err := json.Unmarshal(params, &object); err != nil || object == nil || len(object) != 0 {
				return nil, errors.New("describe params must be an empty object")
			}
		}
		return readInstructions(instructions)
	})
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
