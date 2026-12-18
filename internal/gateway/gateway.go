package gateway

import (
	"context"
	"errors"
	"io"
	"maps"
	"slices"
	"time"

	"farexec/internal/resource"
	"farexec/internal/rpc"
	"farexec/internal/transfer"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type listInput struct {
	Target *string `json:"target,omitempty" jsonschema:"Remote URI, for example remote://alpha. Omit to list all configured remotes offline."`
}

type remoteInfo struct {
	URI          string  `json:"uri"`
	Description  string  `json:"description"`
	Instructions *string `json:"instructions,omitempty"`
	Error        string  `json:"error,omitempty"`
}

type listResult struct {
	Remotes []remoteInfo `json:"remotes"`
}

type discovery struct {
	remotes                          map[string]remoteConfig
	timeout                          time.Duration
	pollWait, defaultYield, maxYield time.Duration
	conns                            connections
	transfers                        *transfer.Manager
	localRoots                       []string
}

// Run serves the gateway tools over MCP stdio.
func Run(ctx context.Context, configPath string) error {
	cfg, timeout, err := loadConfig(configPath)
	if err != nil {
		return err
	}
	d := discovery{
		remotes:      cfg.Remotes,
		timeout:      timeout,
		pollWait:     cfg.pollWait,
		defaultYield: cfg.defaultYield,
		maxYield:     cfg.maxYield,
		conns:        connections{clients: make(map[string]*remoteConnection), stop: make(chan struct{})},
		transfers:    transfer.New(),
		localRoots:   cfg.Transfer.LocalRoots,
	}
	defer d.conns.close()
	defer d.transfers.Close()

	server := mcp.NewServer(&mcp.Implementation{Name: "farexec", Version: "0.1.0"}, nil)
	mcp.AddTool(server, &mcp.Tool{
		Name:        "remote_list",
		Description: "List configured remotes offline or fetch instructions from one remote.",
	}, d.list)
	d.addInstanceTools(server)
	d.addFileTools(server)
	d.addJobTools(server)
	d.addTransferTool(server)
	err = server.Run(ctx, &mcp.StdioTransport{})
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		return nil
	}
	return err
}

func (d *discovery) list(ctx context.Context, _ *mcp.CallToolRequest, input listInput) (*mcp.CallToolResult, listResult, error) {
	if input.Target == nil {
		result := listResult{Remotes: make([]remoteInfo, 0, len(d.remotes))}
		for _, alias := range slices.Sorted(maps.Keys(d.remotes)) {
			uri := resource.URI{Remote: alias}
			result.Remotes = append(result.Remotes, remoteInfo{URI: uri.String(), Description: d.remotes[alias].Description})
		}
		return nil, result, nil
	}
	u, err := parseTarget(*input.Target)
	if err != nil {
		return nil, listResult{}, err
	}
	remote, ok := d.remotes[u.Remote]
	if !ok {
		return nil, listResult{}, errors.New("target remote is not configured")
	}

	entry := remoteInfo{URI: u.String(), Description: remote.Description}
	entry.Instructions, entry.Error = d.describe(ctx, u.Remote, remote)
	return nil, listResult{Remotes: []remoteInfo{entry}}, nil
}

func (d *discovery) describe(ctx context.Context, alias string, remote remoteConfig) (*string, string) {
	ctx, cancel := context.WithTimeout(ctx, d.timeout)
	defer cancel()
	client, err := d.conns.get(ctx, alias, remote)
	var result describeResult
	if err == nil {
		err = client.Call(ctx, "describe", struct{}{}, &result)
	}
	logRemoteRPCError(alias, "describe", client, err)
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return nil, "remote describe timed out"
	case errors.Is(err, context.Canceled):
		return nil, "remote describe was canceled"
	case client == nil:
		return nil, "could not start remote RPC command"
	case errors.Is(err, rpc.ErrMethodNotFound):
		return nil, "remote RPC does not support describe"
	case errors.Is(err, io.EOF):
		return nil, "remote RPC connection closed before describe replied"
	case err != nil:
		select {
		case <-client.Done():
			return nil, "remote RPC failed. Check that stdout carries only JSON-RPC responses"
		default:
			return nil, "remote describe failed. Check executor instructions and response format"
		}
	case result.Instructions == nil:
		return nil, "remote describe response is missing instructions"
	case len(*result.Instructions) > maxInstructionsBytes:
		return nil, "remote instructions exceed 64 KiB"
	default:
		return result.Instructions, ""
	}
}
