package gateway

import (
	"context"
	"errors"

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
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	client, err := d.conns.get(ctx, alias, remote)
	if err != nil {
		logRemoteRPCError(alias, method, nil, err)
		return errors.New("could not connect to remote executor")
	}
	err = client.Call(ctx, method, params, result)
	logRemoteRPCError(alias, method, client, err)
	var public rpc.PublicError
	switch {
	case err == nil:
		return nil
	case errors.Is(err, rpc.ErrRequestTooLarge):
		return errors.New("encoded RPC request exceeds 4 MiB. Nothing was submitted. Reduce the request size and retry")
	case errors.As(err, &public):
		return public
	case errors.Is(err, rpc.ErrMethodNotFound):
		return errors.New("remote executor does not support this operation")
	}
	message := "remote RPC failed before returning a usable response"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		message = "remote RPC timed out"
	case errors.Is(err, context.Canceled):
		message = "remote RPC wait was canceled"
	}
	switch method {
	case "exec.start", "exec.cancel", "instance.create", "instance.update", "instance.archive", "fs.write":
		message += unknownOutcome
	case "fs.edit":
		if edit, ok := params.(fileEditParams); !ok || !edit.preview() {
			message += unknownOutcome
		}
	}
	return errors.New(message)
}
