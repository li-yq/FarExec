package instance

import (
	"bytes"
	"errors"
	"os"
	"path"
	"strings"

	"github.com/pelletier/go-toml/v2"
)

const sharedWorkspacesMount = "/workspaces"

type config struct {
	Server    map[string]any `toml:"server"`
	Instances struct {
		MetadataStorage  string `toml:"metadata_storage"`
		WorkspaceMount   string `toml:"workspace_mount"`
		WorkspaceStorage string `toml:"workspace_storage"`
		ShareWorkspaces  bool   `toml:"share_workspaces"`
	} `toml:"instances"`
	Isolation struct {
		Type    string   `toml:"type"`
		Command []string `toml:"command"`
	} `toml:"isolation"`
	Execution struct {
		Default string `toml:"default"`
	} `toml:"execution"`
	Executors map[string]executorSpec `toml:"executors"`
}

// Store manages the instances configured for an executor.
type Store struct {
	root             string
	workspaceRoot    string
	shareWorkspaces  bool
	workdir          string
	isolationCommand []string
}

func Open(configPath string) (*Store, error) {
	store, _, err := OpenWithExecution(configPath)
	return store, err
}

// OpenWithExecution loads the instance store and the configuration for job routing.
func OpenWithExecution(configPath string) (*Store, ExecutionConfig, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, ExecutionConfig{}, errors.New("cannot read executor configuration")
	}
	var cfg config
	if err := toml.NewDecoder(bytes.NewReader(data)).DisallowUnknownFields().Decode(&cfg); err != nil {
		return nil, ExecutionConfig{}, errors.New("invalid executor configuration")
	}
	if !absolutePath(cfg.Instances.MetadataStorage) {
		return nil, ExecutionConfig{}, errors.New("instances.metadata_storage must be an absolute path")
	}
	root := path.Clean(cfg.Instances.MetadataStorage)
	workspaceRoot := cfg.Instances.WorkspaceStorage
	if workspaceRoot != "" {
		if !absolutePath(workspaceRoot) {
			return nil, ExecutionConfig{}, errors.New("instances.workspace_storage must be an absolute path")
		}
		workspaceRoot = path.Clean(workspaceRoot)
		if pathsOverlap(root, workspaceRoot) {
			return nil, ExecutionConfig{}, errors.New("instances.metadata_storage and instances.workspace_storage must be separate directories")
		}
	}
	if cfg.Instances.ShareWorkspaces && workspaceRoot == "" {
		return nil, ExecutionConfig{}, errors.New("instances.share_workspaces requires instances.workspace_storage")
	}
	workdir := cfg.Instances.WorkspaceMount
	if workdir == "" {
		workdir = "/workspace"
	}
	if !absolutePath(workdir) {
		return nil, ExecutionConfig{}, errors.New("instances.workspace_mount must be an absolute sandbox path")
	}
	workdir = path.Clean(workdir)
	if workdir == "/" {
		return nil, ExecutionConfig{}, errors.New("instances.workspace_mount cannot mount over the sandbox root")
	}
	for _, reserved := range []string{"/usr", "/bin", "/lib", "/lib64", "/tmp", "/proc", "/dev"} {
		if workdir == reserved || strings.HasPrefix(workdir, reserved+"/") {
			return nil, ExecutionConfig{}, errors.New("instances.workspace_mount overlaps a sandbox mount")
		}
	}
	if cfg.Instances.ShareWorkspaces && pathsOverlap(workdir, sharedWorkspacesMount) {
		return nil, ExecutionConfig{}, errors.New("instances.workspace_mount overlaps the shared workspaces mount")
	}
	if cfg.Isolation.Type != "bwrap" {
		return nil, ExecutionConfig{}, errors.New("isolation.type must be bwrap")
	}
	if cfg.Isolation.Command != nil && !validCommand(cfg.Isolation.Command) {
		return nil, ExecutionConfig{}, errors.New("isolation.command must name a program and contain no NUL bytes")
	}
	execution, err := loadExecution(cfg.Execution.Default, cfg.Executors)
	if err != nil {
		return nil, ExecutionConfig{}, err
	}
	s := &Store{
		root:             root,
		workspaceRoot:    workspaceRoot,
		shareWorkspaces:  cfg.Instances.ShareWorkspaces,
		workdir:          workdir,
		isolationCommand: cfg.Isolation.Command,
	}
	if err := s.initRoot(); err != nil {
		return nil, ExecutionConfig{}, err
	}
	return s, execution, nil
}

func validCommand(argv []string) bool {
	if len(argv) == 0 || argv[0] == "" {
		return false
	}
	for _, arg := range argv {
		if strings.ContainsRune(arg, '\x00') {
			return false
		}
	}
	return true
}

func pathsOverlap(a, b string) bool {
	return a == b || a == "/" || b == "/" ||
		strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func absolutePath(name string) bool {
	return path.IsAbs(name) && !strings.ContainsRune(name, '\x00')
}

func (s *Store) Workdir() string { return s.workdir }
