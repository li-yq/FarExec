package instance

import (
	"bytes"
	"encoding/json"
	"errors"

	"farexec/internal/resource"
	"farexec/internal/rpc"
)

type record struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Workdir     string `json:"workdir"`
	Archived    bool   `json:"archived"`
}

type instanceList struct {
	Instances []record `json:"instances"`
}

type metadata struct {
	Description string `json:"description"`
	Archived    bool   `json:"archived"`
}

var (
	errInvalidName = errors.New("invalid instance name")
	errNotFound    = errors.New("instance does not exist")
	errExists      = errors.New("instance already exists")
	errArchived    = errors.New("instance is archived")
	errBusy        = errors.New("instance is busy")
)

// ErrFileBusy indicates transient contention preparing a file write helper.
var ErrFileBusy = errors.New("instance is busy")

func validName(name string) bool {
	u, err := resource.Parse("remote://" + name + "@instance")
	return err == nil && u.Instance == name && u.Remote == "instance" && u.Path == ""
}

// ArchiveCheck verifies persistent jobs without holding the activity lock.
// Its returned function rechecks local storage only, under the exclusive lock.
type ArchiveCheck func(name string) (recheck func() error, err error)

func (s *Store) Handle(method string, params json.RawMessage) (any, error) {
	return s.HandleWithArchiveCheck(method, params, nil)
}

func (s *Store) HandleWithArchiveCheck(method string, params json.RawMessage, check ArchiveCheck) (any, error) {
	switch method {
	case "instance.create":
		var p struct {
			Name        string `json:"name"`
			Description string `json:"description"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return s.create(p.Name, p.Description)
	case "instance.list":
		var p struct {
			Archived bool `json:"archived"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return s.list(p.Archived)
	case "instance.update":
		var p struct {
			Instance    string  `json:"instance"`
			Description *string `json:"description"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		if p.Description == nil {
			return nil, errors.New("description is required")
		}
		return s.change(p.Instance, p.Description, nil)
	case "instance.archive":
		var p struct {
			Instance string `json:"instance"`
		}
		if err := decodeParams(params, &p); err != nil {
			return nil, err
		}
		return s.change(p.Instance, nil, check)
	default:
		return nil, rpc.ErrMethodNotFound
	}
}

func decodeParams(raw json.RawMessage, dst any) error {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		raw = json.RawMessage(`{}`)
	}
	if raw[0] != '{' || !json.Valid(raw) {
		return errors.New("instance params must be a JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return errors.New("invalid instance params")
	}
	return nil
}

func (s *Store) record(name string, m metadata) record {
	return record{Name: name, Description: m.Description, Workdir: s.workdir, Archived: m.Archived}
}
