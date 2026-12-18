package gateway

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path"
	"slices"

	"farexec/internal/localtar"
	"farexec/internal/resource"
	"farexec/internal/transfer"
	"farexec/internal/transport"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type transferInput struct {
	SourceBase  string   `json:"source_base" jsonschema:"Absolute source directory URI in a remote instance or a configured local root."`
	TargetBase  string   `json:"target_base" jsonschema:"Absolute target directory URI in a remote instance or a configured local root."`
	Files       []string `json:"files" jsonschema:"Literal relative paths to copy. Use a single dot to copy the contents of the source base."`
	Overwrite   bool     `json:"overwrite,omitempty" jsonschema:"Allow replacement of existing files."`
	YieldTimeMS *int64   `json:"yield_time_ms,omitempty" jsonschema:"Milliseconds to wait for transfer progress. Zero returns the submission receipt."`
}

func (d *discovery) addTransferTool(server *mcp.Server) {
	mcp.AddTool(server, &mcp.Tool{
		Name: "remote_transfer", Description: "Stream files between instances or between an instance and a configured local directory.",
	}, d.startTransfer)
}

func (d *discovery) transferBase(raw string) (resource.URI, error) {
	u, err := resource.Parse(raw)
	if err != nil || !path.IsAbs(u.Path) || u.Remote != "" && u.Instance == "" {
		return resource.URI{}, errors.New("must be an absolute directory URI in a remote instance or on the gateway")
	}
	if u.Remote != "" {
		if _, ok := d.remotes[u.Remote]; !ok {
			return resource.URI{}, errors.New("remote is not configured")
		}
	}
	return u, nil
}

func (d *discovery) startTransfer(ctx context.Context, _ *mcp.CallToolRequest, input transferInput) (*mcp.CallToolResult, transfer.Snapshot, error) {
	var zero transfer.Snapshot
	source, err := d.transferBase(input.SourceBase)
	if err != nil {
		return nil, zero, fmt.Errorf("invalid source_base: %w", err)
	}
	target, err := d.transferBase(input.TargetBase)
	if err != nil {
		return nil, zero, fmt.Errorf("invalid target_base: %w", err)
	}
	if source.Remote == "" && target.Remote == "" {
		return nil, zero, errors.New("a transfer must have at least one remote endpoint")
	}
	if (source.Remote == "" || target.Remote == "") && len(d.localRoots) == 0 {
		return nil, zero, errors.New("local transfers are disabled")
	}
	if err := transfer.ValidateFiles(input.Files); err != nil {
		return nil, zero, err
	}
	yield, err := d.yieldDuration(input.YieldTimeMS)
	if err != nil {
		return nil, zero, err
	}
	if d.sameTransferInstance(source, target) && transferPathsOverlap(source.Path, target.Path, input.Files) {
		return nil, zero, errors.New("source and target paths overlap in the same instance")
	}

	pull, err := d.transferCommand(source, input.Files, false, false)
	if err != nil {
		return nil, zero, fmt.Errorf("prepare transfer source: %w", err)
	}
	push, err := d.transferCommand(target, input.Files, true, input.Overwrite)
	if err != nil {
		for _, file := range pull.ExtraFiles {
			_ = file.Close()
		}
		return nil, zero, fmt.Errorf("prepare transfer target: %w", err)
	}
	result, err := d.transfers.Start(ctx, pull, push, yield)
	return nil, result, err
}

func (d *discovery) transferCommand(base resource.URI, files []string, push, overwrite bool) (*exec.Cmd, error) {
	if base.Remote == "" {
		return localtar.Command(d.localRoots, base.Path, files, push, overwrite)
	}
	remote := d.remotes[base.Remote]
	if push {
		args := []string{"push", "--instance", base.Instance, "--base", base.Path}
		if overwrite {
			args = append(args, "--overwrite")
		}
		return transport.Command(remote.Command, remote.Escape, args...)
	}
	args := []string{"pull", "--instance", base.Instance, "--base", base.Path, "--"}
	return transport.Command(remote.Command, remote.Escape, append(args, files...)...)
}

func (d *discovery) sameTransferInstance(source, target resource.URI) bool {
	if source.Instance == "" || source.Instance != target.Instance {
		return false
	}
	a, b := d.remotes[source.Remote], d.remotes[target.Remote]
	return source.Remote == target.Remote || a.Escape == b.Escape && slices.Equal(a.Command, b.Command)
}

// In the same instance, a selected path can overlap a member on the other
// side even when their names differ relative to their respective bases.
func transferPathsOverlap(source, target string, files []string) bool {
	sources := make(map[string]struct{}, len(files))
	targets := make(map[string]struct{}, len(files))
	for _, name := range files {
		sources[path.Join(source, name)] = struct{}{}
		targets[path.Join(target, name)] = struct{}{}
	}
	return containsTransferPath(sources, targets) || containsTransferPath(targets, sources)
}

func containsTransferPath(parents, children map[string]struct{}) bool {
	for name := range children {
		for {
			if _, ok := parents[name]; ok {
				return true
			}
			if name == "/" {
				break
			}
			name = path.Dir(name)
		}
	}
	return false
}
