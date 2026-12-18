package instance

import (
	"bytes"
	"errors"
	"os"
	"path"
	"strings"

	"github.com/pelletier/go-toml/v2"
)

type executorConfig struct {
	Type string `toml:"type"`
}

type config struct {
	Server    map[string]any `toml:"server"`
	Instances struct {
		Root    string `toml:"root"`
		Workdir string `toml:"workdir"`
	} `toml:"instances"`
	Isolation struct {
		Type    string   `toml:"type"`
		Command []string `toml:"command"`
	} `toml:"isolation"`
	Execution struct {
		Default string `toml:"default"`
	} `toml:"execution"`
	Executors map[string]executorConfig `toml:"executors"`
}

// Store manages the instances configured for an executor.
type Store struct {
	root             string
	workdir          string
	isolationCommand []string
	defaultExecutor  string
	executors        map[string]executorConfig
}

func Open(configPath string) (*Store, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, errors.New("cannot read executor configuration")
	}
	var cfg config
	if err := toml.NewDecoder(bytes.NewReader(data)).DisallowUnknownFields().Decode(&cfg); err != nil {
		return nil, errors.New("invalid executor configuration")
	}
	if !absolutePath(cfg.Instances.Root) {
		return nil, errors.New("instances.root must be an absolute path")
	}
	workdir := cfg.Instances.Workdir
	if workdir == "" {
		workdir = "/workspace"
	}
	if !absolutePath(workdir) {
		return nil, errors.New("instances.workdir must be an absolute sandbox path")
	}
	workdir = path.Clean(workdir)
	if workdir == "/" {
		return nil, errors.New("instances.workdir cannot mount over the sandbox root")
	}
	for _, reserved := range []string{"/usr", "/bin", "/lib", "/lib64", "/tmp", "/proc", "/dev"} {
		if workdir == reserved || strings.HasPrefix(workdir, reserved+"/") {
			return nil, errors.New("instances.workdir overlaps a sandbox mount")
		}
	}
	if cfg.Isolation.Type != "bwrap" {
		return nil, errors.New("isolation.type must be bwrap")
	}
	if cfg.Isolation.Command != nil && !validCommand(cfg.Isolation.Command) {
		return nil, errors.New("isolation.command must name a program and contain no NUL bytes")
	}
	for name, executor := range cfg.Executors {
		if name == "" || executor.Type != "local" {
			return nil, errors.New("executors must have a name and type local")
		}
	}
	s := &Store{
		root:             path.Clean(cfg.Instances.Root),
		workdir:          workdir,
		isolationCommand: cfg.Isolation.Command,
		defaultExecutor:  cfg.Execution.Default,
		executors:        cfg.Executors,
	}
	if s.defaultExecutor == "" || s.CheckExecutor("") != nil {
		return nil, errors.New("execution.default must name a configured executor")
	}
	if err := s.initRoot(); err != nil {
		return nil, err
	}
	return s, nil
}

func absolutePath(name string) bool {
	return path.IsAbs(name) && !strings.ContainsRune(name, '\x00')
}

func (s *Store) Workdir() string { return s.workdir }

func (s *Store) CheckExecutor(name string) error {
	if name == "" {
		name = s.defaultExecutor
	}
	if _, ok := s.executors[name]; !ok {
		return errors.New("unknown executor")
	}
	return nil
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
