package gateway

import (
	"context"
	"errors"

	"farexec/internal/resource"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type instanceInfo struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Workdir     string `json:"workdir"`
	Archived    bool   `json:"archived"`
	URI         string `json:"uri"`
}

func (i *instanceInfo) setURI(remote, expected string) error {
	u := resource.URI{Remote: remote, Instance: i.Name}
	if parsed, err := parseInstanceTarget(u.String()); err != nil || parsed != u || expected != "" && i.Name != expected {
		return errors.New("remote RPC returned an invalid instance")
	}
	i.URI = u.String()
	return nil
}

type instanceListInput struct {
	Target   string `json:"target" jsonschema:"Remote URI such as remote://alpha."`
	Archived *bool  `json:"archived,omitempty"`
}

type instanceListResult struct {
	Instances []instanceInfo `json:"instances"`
}

type instanceCreateInput struct {
	Target      string  `json:"target" jsonschema:"Remote URI such as remote://alpha."`
	Name        string  `json:"name"`
	Description *string `json:"description,omitempty"`
}

type instanceUpdateInput struct {
	Target      string `json:"target" jsonschema:"Instance URI such as remote://prep@alpha."`
	Description string `json:"description"`
}

type instanceArchiveInput struct {
	Target string `json:"target" jsonschema:"Instance URI such as remote://prep@alpha."`
}

func (d *discovery) addInstanceTools(server *mcp.Server) {
	mcp.AddTool(server, &mcp.Tool{Name: "remote_instance_list", Description: "List instances on a remote."}, d.instanceList)
	mcp.AddTool(server, &mcp.Tool{Name: "remote_instance_create", Description: "Create an instance on a remote."}, d.instanceCreate)
	mcp.AddTool(server, &mcp.Tool{Name: "remote_instance_update", Description: "Update an instance description."}, d.instanceUpdate)
	mcp.AddTool(server, &mcp.Tool{Name: "remote_instance_archive", Description: "Archive an instance."}, d.instanceArchive)
}

func (d *discovery) instanceList(ctx context.Context, _ *mcp.CallToolRequest, input instanceListInput) (*mcp.CallToolResult, instanceListResult, error) {
	u, err := parseTarget(input.Target)
	if err != nil {
		return nil, instanceListResult{}, err
	}
	params := struct {
		Archived *bool `json:"archived,omitempty"`
	}{input.Archived}
	var result instanceListResult
	if err := d.call(ctx, u.Remote, "instance.list", params, &result); err != nil {
		return nil, instanceListResult{}, err
	}
	for i := range result.Instances {
		if err := result.Instances[i].setURI(u.Remote, ""); err != nil {
			return nil, instanceListResult{}, err
		}
	}
	if result.Instances == nil {
		result.Instances = []instanceInfo{}
	}
	return nil, result, nil
}

func (d *discovery) instanceCreate(ctx context.Context, _ *mcp.CallToolRequest, input instanceCreateInput) (*mcp.CallToolResult, instanceInfo, error) {
	u, err := parseTarget(input.Target)
	if err != nil {
		return nil, instanceInfo{}, err
	}
	params := struct {
		Name        string  `json:"name"`
		Description *string `json:"description,omitempty"`
	}{input.Name, input.Description}
	result, err := d.callInstance(ctx, u.Remote, input.Name, "instance.create", params)
	return nil, result, err
}

func (d *discovery) instanceUpdate(ctx context.Context, _ *mcp.CallToolRequest, input instanceUpdateInput) (*mcp.CallToolResult, instanceInfo, error) {
	u, err := parseInstanceTarget(input.Target)
	if err != nil {
		return nil, instanceInfo{}, err
	}
	params := struct {
		Instance    string `json:"instance"`
		Description string `json:"description"`
	}{u.Instance, input.Description}
	result, err := d.callInstance(ctx, u.Remote, u.Instance, "instance.update", params)
	return nil, result, err
}

func (d *discovery) instanceArchive(ctx context.Context, _ *mcp.CallToolRequest, input instanceArchiveInput) (*mcp.CallToolResult, instanceInfo, error) {
	u, err := parseInstanceTarget(input.Target)
	if err != nil {
		return nil, instanceInfo{}, err
	}
	params := struct {
		Instance string `json:"instance"`
	}{u.Instance}
	result, err := d.callInstance(ctx, u.Remote, u.Instance, "instance.archive", params)
	return nil, result, err
}

func (d *discovery) callInstance(ctx context.Context, remote, instance, method string, params any) (instanceInfo, error) {
	var result instanceInfo
	if err := d.call(ctx, remote, method, params, &result); err != nil {
		return instanceInfo{}, err
	}
	if err := result.setURI(remote, instance); err != nil {
		return instanceInfo{}, err
	}
	return result, nil
}
