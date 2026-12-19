package gateway

import (
	"context"
	"errors"
	"fmt"

	"farexec/internal/resource"
	"farexec/internal/rpc"
)

const unknownOutcome = ". The outcome of the operation is unknown"

func parseScopeTarget(raw string) (resource.URI, error) {
	u, err := resource.Parse(raw)
	if err != nil || u.Remote == "" || u.Path != "" || u.String() != raw {
		return resource.URI{}, errors.New("target must be a remote or instance URI")
	}
	return u, nil
}

func parseInstanceTarget(raw string) (resource.URI, error) {
	u, err := parseScopeTarget(raw)
	if err != nil || u.Instance == "" {
		return resource.URI{}, errors.New("target must be an instance URI such as remote://prep@alpha")
	}
	return u, nil
}

func (d *discovery) call(ctx context.Context, alias, method string, params, result any) error {
	remote, ok := d.remotes[alias]
	if !ok {
		return errors.New("target remote is not configured")
	}
	timeout := d.timeout
	if method == "exec.start" {
		timeout = d.submitTimeout
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	for attempt := 0; ; attempt++ {
		client, err := d.rpcClient(ctx, alias, remote)
		if err != nil {
			logRemoteRPCError(alias, method, err)
			reason := "could not start RPC transport"
			if errors.Is(err, context.DeadlineExceeded) {
				reason = "RPC timed out before starting the transport"
			} else if errors.Is(err, context.Canceled) {
				reason = "RPC was canceled before starting the transport"
			}
			return fmt.Errorf("%s %s: %s. The request was not sent", alias, method, reason)
		}
		err = client.Call(ctx, method, params, result)
		if err == nil {
			return nil
		}
		logRemoteRPCError(alias, method, err)
		var failure *rpc.CallError
		if attempt == 0 && ctx.Err() == nil && errors.As(err, &failure) && failure.Disconnected() &&
			canRetryAfterDisconnect(method, params, failure.MayHaveRun) {
			continue
		}
		return requestError(alias, method, params, err)
	}
}

type remoteRPC interface {
	Call(context.Context, string, any, any) error
}

func (d *discovery) rpcClient(ctx context.Context, alias string, remote remoteConfig) (remoteRPC, error) {
	if remote.socket != nil {
		return rpc.HTTPClient{URL: remote.socket.Address.Origin + "/rpc", Do: remote.socket.Do}, nil
	}
	return d.conns.get(ctx, alias, remote)
}

func canRetryAfterDisconnect(method string, params any, mayHaveRun bool) bool {
	switch method {
	case "exec.poll", "exec.list", "exec.cancel":
		return false
	}
	if !mayHaveRun {
		return true
	}
	switch method {
	case "describe", "instance.list", "fs.read":
		return true
	case "fs.edit":
		edit, ok := params.(fileEditParams)
		return ok && edit.preview()
	default:
		// Job reads can depend on the original Executor process.
		return false
	}
}

func requestError(alias, method string, params any, err error) error {
	var public rpc.PublicError
	switch {
	case errors.Is(err, rpc.ErrRequestTooLarge):
		return errors.New("encoded RPC request exceeds 4 MiB. Nothing was submitted. Reduce the request size and retry")
	case errors.As(err, &public):
		return fmt.Errorf("%s %s: %w", alias, method, public)
	case errors.Is(err, rpc.ErrMethodNotFound):
		return fmt.Errorf("%s %s: remote executor does not support this operation", alias, method)
	}

	message := "remote RPC failed. Executor returned an error"
	mayHaveRun := true
	var failure *rpc.CallError
	if errors.Is(err, rpc.ErrResponseTooLarge) {
		message = "remote RPC response exceeds 4 MiB"
	} else if errors.As(err, &failure) {
		mayHaveRun = failure.MayHaveRun
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			message = "remote RPC timed out while " + failure.Stage
		case errors.Is(err, context.Canceled):
			message = "remote RPC was canceled while " + failure.Stage
		case failure.Disconnected():
			message = "remote RPC transport closed while " + failure.Stage
		default:
			message = "remote RPC protocol failure while " + failure.Stage + ". Check that stdout carries only JSON-RPC responses"
		}
	}
	switch {
	case !mayHaveRun:
		message += ". The request was not sent"
	case method == "exec.start":
		message += unknownOutcome + ". Check remote_jobs before resubmitting"
	case method == "exec.cancel", method == "instance.create", method == "instance.update",
		method == "instance.archive", method == "fs.write":
		message += unknownOutcome
	case method == "fs.edit":
		if edit, ok := params.(fileEditParams); !ok || !edit.preview() {
			message += unknownOutcome
		}
	}
	return fmt.Errorf("%s %s: %s", alias, method, message)
}
