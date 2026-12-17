package gateway

import (
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	"farexec/internal/resource"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const maxFileTextBytes = 512 << 10

type fileReadInput struct {
	Path   string `json:"path" jsonschema:"Absolute remote path URI such as remote://prep@alpha/workspace/file.txt."`
	Offset *int   `json:"offset,omitempty" jsonschema:"First line or directory entry, starting at 1. Default is 1."`
	Limit  *int   `json:"limit,omitempty" jsonschema:"Maximum lines or directory entries. Default is 200."`
}

type fileWriteInput struct {
	Path            string  `json:"path" jsonschema:"Absolute remote path URI under the instance workdir."`
	Content         string  `json:"content" jsonschema:"Entire UTF-8 file content, at most 512 KiB. May be empty."`
	ExpectedVersion *string `json:"expected_version,omitempty"`
}

type textEdit struct {
	OldText string `json:"oldText" jsonschema:"Nonempty text to match exactly once in the original file."`
	NewText string `json:"newText" jsonschema:"Replacement text. An empty string deletes the match."`
}

type fileEditInput struct {
	Path            string     `json:"path" jsonschema:"Absolute remote path URI under the instance workdir."`
	Edits           []textEdit `json:"edits"`
	ExpectedVersion *string    `json:"expected_version,omitempty"`
	DryRun          *bool      `json:"dry_run,omitempty"`
}

type fileParams struct {
	Instance string `json:"instance"`
	Path     string `json:"path"`
}

type fileEditParams struct {
	fileParams
	Edits           []textEdit `json:"edits"`
	ExpectedVersion *string    `json:"expected_version,omitempty"`
	DryRun          *bool      `json:"dry_run,omitempty"`
}

func (p fileEditParams) preview() bool { return p.DryRun != nil && *p.DryRun }

type fileEntry struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
	URI  string `json:"uri,omitempty"`
}

type fileReadResult struct {
	Kind       string      `json:"kind"`
	Content    string      `json:"content"`
	Version    string      `json:"version"`
	Offset     int         `json:"offset"`
	Count      int         `json:"count"`
	Truncated  bool        `json:"truncated"`
	NextOffset *int        `json:"next_offset,omitempty"`
	Entries    []fileEntry `json:"entries"`
}

type fileWriteResult struct {
	Version string `json:"version"`
}

type fileEditResult struct {
	Version       string `json:"version"`
	Diff          string `json:"diff"`
	DryRun        bool   `json:"dry_run"`
	DiffTruncated bool   `json:"diff_truncated,omitempty"`
}

func (d *discovery) addFileTools(server *mcp.Server) {
	mcp.AddTool(server, &mcp.Tool{Name: "remote_read", Description: "Read a page of UTF-8 text or list a page of directory entries."}, d.readFile)
	mcp.AddTool(server, &mcp.Tool{Name: "remote_write", Description: "Create or replace a UTF-8 file, optionally checking its version."}, d.writeFile)
	mcp.AddTool(server, &mcp.Tool{Name: "remote_edit", Description: "Apply or preview a batch of exact text replacements in a UTF-8 file."}, d.editFile)
}

func parseFilePath(raw string) (resource.URI, error) {
	u, err := resource.Parse(raw)
	if err != nil || u.Remote == "" || u.Instance == "" || u.Path == "" {
		return resource.URI{}, errors.New("path must be an absolute remote path URI such as remote://prep@alpha/workspace/file.txt")
	}
	return u, nil
}

func (d *discovery) readFile(ctx context.Context, _ *mcp.CallToolRequest, input fileReadInput) (*mcp.CallToolResult, fileReadResult, error) {
	u, err := parseFilePath(input.Path)
	if err != nil {
		return nil, fileReadResult{}, err
	}
	if input.Offset != nil && *input.Offset < 1 || input.Limit != nil && *input.Limit < 1 {
		return nil, fileReadResult{}, errors.New("offset and limit must be positive")
	}
	params := struct {
		fileParams
		Offset *int `json:"offset,omitempty"`
		Limit  *int `json:"limit,omitempty"`
	}{fileParams{Instance: u.Instance, Path: u.Path}, input.Offset, input.Limit}
	var result fileReadResult
	if err := d.call(ctx, u.Remote, "fs.read", params, &result); err != nil {
		return nil, fileReadResult{}, err
	}
	if err := result.setEntryURIs(u); err != nil {
		return nil, fileReadResult{}, err
	}
	return nil, result, nil
}

func (r *fileReadResult) setEntryURIs(u resource.URI) error {
	if r.Kind != "dir" && (r.Kind != "file" || len(r.Entries) != 0) {
		return errors.New("remote RPC returned an invalid read result")
	}
	if r.Entries == nil {
		r.Entries = []fileEntry{}
	}
	base := strings.TrimRight(u.Path, "/") + "/"
	for i := range r.Entries {
		e := &r.Entries[i]
		if e.Name == "" || e.Name == "." || e.Name == ".." || strings.ContainsAny(e.Name, "/\x00") || !utf8.ValidString(e.Name) {
			return errors.New("remote RPC returned an invalid directory entry name")
		}
		switch e.Kind {
		case "file", "dir", "symlink", "other":
		default:
			return errors.New("remote RPC returned an invalid directory entry kind")
		}
		u.Path = base + e.Name
		e.URI = u.String()
	}
	return nil
}

func validFileText(s string) bool { return len(s) <= maxFileTextBytes && utf8.ValidString(s) }

func (d *discovery) writeFile(ctx context.Context, _ *mcp.CallToolRequest, input fileWriteInput) (*mcp.CallToolResult, fileWriteResult, error) {
	u, err := parseFilePath(input.Path)
	if err != nil {
		return nil, fileWriteResult{}, err
	}
	if !validFileText(input.Content) {
		return nil, fileWriteResult{}, errors.New("content must be UTF-8 and at most 512 KiB")
	}
	params := struct {
		fileParams
		Content         string  `json:"content"`
		ExpectedVersion *string `json:"expected_version,omitempty"`
	}{fileParams{Instance: u.Instance, Path: u.Path}, input.Content, input.ExpectedVersion}
	var result fileWriteResult
	if err := d.call(ctx, u.Remote, "fs.write", params, &result); err != nil {
		return nil, fileWriteResult{}, err
	}
	if result.Version == "" {
		return nil, fileWriteResult{}, errors.New("remote RPC returned an invalid write result" + unknownOutcome)
	}
	return nil, result, nil
}

func (d *discovery) editFile(ctx context.Context, _ *mcp.CallToolRequest, input fileEditInput) (*mcp.CallToolResult, fileEditResult, error) {
	u, err := parseFilePath(input.Path)
	if err != nil {
		return nil, fileEditResult{}, err
	}
	if len(input.Edits) == 0 {
		return nil, fileEditResult{}, errors.New("edits must contain at least one replacement")
	}
	for _, edit := range input.Edits {
		if edit.OldText == "" || !validFileText(edit.OldText) || !validFileText(edit.NewText) {
			return nil, fileEditResult{}, errors.New("edit text must be UTF-8 and at most 512 KiB, with nonempty oldText")
		}
	}
	params := fileEditParams{fileParams{Instance: u.Instance, Path: u.Path}, input.Edits, input.ExpectedVersion, input.DryRun}
	var result fileEditResult
	if err := d.call(ctx, u.Remote, "fs.edit", params, &result); err != nil {
		return nil, fileEditResult{}, err
	}
	if result.Version == "" || result.DryRun != params.preview() {
		message := "remote RPC returned an invalid edit result"
		if !params.preview() {
			message += unknownOutcome
		}
		return nil, fileEditResult{}, errors.New(message)
	}
	return nil, result, nil
}
