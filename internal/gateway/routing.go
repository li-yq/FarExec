package gateway

import (
	"context"
	"errors"

	"farexec/internal/resource"
	"farexec/internal/rpc"
)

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
		return errors.New("could not connect to remote executor")
	}
	err = client.Call(ctx, method, params, result)
	var public rpc.PublicError
	switch {
	case err == nil:
		return nil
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
	case "exec.start", "exec.cancel", "instance.create", "instance.update", "instance.archive":
		message += ". The outcome of the operation is unknown"
	}
	return errors.New(message)
}
