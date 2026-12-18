package fileservice

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os/exec"
	"time"

	"farexec/internal/diagnostics"
	"farexec/internal/fileops"
	"farexec/internal/instance"
	"farexec/internal/rpc"
)

const (
	maxParams = 4 << 20
	maxInput  = maxParams + 128 // Allow for the helper envelope.
	maxOutput = 8 << 20         // Allow JSON escaping of old and new text in a diff.
	timeout   = 10 * time.Second
)

type request struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type reply[T any] struct {
	Result T      `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// Handle runs one file operation in the instance sandbox.
func Handle(ctx context.Context, store *instance.Store, method string, params json.RawMessage) (any, error) {
	var target struct {
		Instance string          `json:"instance"`
		DryRun   json.RawMessage `json:"dry_run"`
	}
	switch method {
	case "fs.read", "fs.write", "fs.edit":
	default:
		return nil, rpc.ErrMethodNotFound
	}
	if len(params) > maxParams || json.Unmarshal(params, &target) != nil || target.Instance == "" {
		return nil, rpc.PublicError("invalid file operation params")
	}
	var input bytes.Buffer
	if err := encode(&input, request{Method: method, Params: params}); err != nil {
		return nil, rpc.PublicError("invalid file operation params")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	write := method != "fs.read"
	preview := method == "fs.edit" && bytes.Equal(target.DryRun, []byte("true"))
	for ctx.Err() == nil {
		cmd, release, err := store.FileCommand(target.Instance, write)
		if errors.Is(err, instance.ErrFileBusy) {
			select {
			case <-ctx.Done():
			case <-time.After(25 * time.Millisecond):
			}
			continue
		}
		if err != nil {
			return nil, rpc.PublicError(err.Error())
		}
		defer release()
		return run(ctx, cmd, &input, write && !preview)
	}
	return nil, contextError(ctx.Err())
}

func run(ctx context.Context, cmd *exec.Cmd, input io.Reader, mutates bool) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, contextError(err)
	}
	var output limitedOutput
	var stderr diagnostics.Stderr
	cmd.Stdin, cmd.Stdout = input, &output
	cmd.Stderr = &stderr
	cmd.WaitDelay = time.Second
	if err := cmd.Start(); err != nil {
		slog.Warn("cannot start sandbox file helper", "component", "executor", "error", err)
		return nil, rpc.PublicError("cannot start sandbox file helper")
	}
	stop := context.AfterFunc(ctx, func() { _ = cmd.Process.Kill() })
	defer stop()
	waitErr := cmd.Wait()
	var response reply[json.RawMessage]
	if !output.exceeded && json.Unmarshal(output.data.Bytes(), &response) == nil {
		if response.Error != "" && len(response.Result) == 0 {
			return nil, rpc.PublicError(response.Error)
		}
		if response.Error == "" && len(response.Result) > 0 && response.Result[0] == '{' {
			return response.Result, nil
		}
	}
	var failure rpc.PublicError
	switch {
	case ctx.Err() != nil:
		failure = contextError(ctx.Err())
	case output.exceeded:
		failure = "file helper response is too large"
	case waitErr != nil:
		failure = "sandbox file helper failed"
	default:
		failure = "invalid file helper response"
	}
	if mutates {
		failure += ". The outcome of the operation is unknown"
	}
	slog.Warn("sandbox file helper failed", "component", "executor", "error", failure, "process_error", waitErr, "stderr", stderr.Take())
	return nil, failure
}

func contextError(err error) rpc.PublicError {
	if errors.Is(err, context.DeadlineExceeded) {
		return "file operation timed out"
	}
	return "file operation canceled"
}

type limitedOutput struct {
	data     bytes.Buffer
	exceeded bool
}

func (o *limitedOutput) Write(p []byte) (int, error) {
	if len(p) > maxOutput-o.data.Len() {
		o.exceeded = true
		return 0, errors.New("file helper response is too large")
	}
	return o.data.Write(p)
}

// RunHelper handles one request on the sandbox process's standard streams.
func RunHelper(in io.Reader, out io.Writer) error {
	if !instance.IsFileHelper() {
		return errors.New("file helper requires its sandbox mount")
	}
	data, err := io.ReadAll(io.LimitReader(in, maxInput+1))
	var req request
	if err != nil || len(data) > maxInput || json.Unmarshal(data, &req) != nil {
		return errors.New("invalid file helper request")
	}
	result, err := fileops.Handle(req.Method, req.Params)
	if err != nil {
		return encode(out, reply[any]{Error: err.Error()})
	}
	return encode(out, reply[any]{Result: result})
}

func encode(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	return enc.Encode(v)
}
