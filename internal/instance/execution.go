package instance

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

// ExecutionConfig defines the named backends available to job management.
type ExecutionConfig struct {
	Default   string
	Executors map[string]ExecutorConfig
}

// ExecutorConfig holds a validated backend configuration.
type ExecutorConfig struct {
	Type          string
	sbatchCommand []string
	resources     map[string]resourceSpec
}

type executorSpec struct {
	Type          string                  `toml:"type"`
	SbatchCommand []string                `toml:"sbatch_command"`
	Resources     map[string]resourceSpec `toml:"resources"`
}

type resourceSpec struct {
	Default *int64 `toml:"default"`
	Min     *int64 `toml:"min"`
	Max     *int64 `toml:"max"`
}

var placeholder = regexp.MustCompile(`\{[^{}]*\}|[{}]`)

func loadExecution(defaultName string, specs map[string]executorSpec) (ExecutionConfig, error) {
	if _, ok := specs[defaultName]; defaultName == "" || !ok {
		return ExecutionConfig{}, errors.New("execution.default must name a configured executor")
	}
	execution := ExecutionConfig{
		Default:   defaultName,
		Executors: make(map[string]ExecutorConfig, len(specs)),
	}
	for name, spec := range specs {
		if name == "" || name == "." || name == ".." || strings.Contains(name, "/") || !utf8.ValidString(name) ||
			strings.IndexFunc(name, func(r rune) bool { return r < ' ' || r == 0x7f }) >= 0 {
			return ExecutionConfig{}, fmt.Errorf("executor name %q must be a valid path segment", name)
		}
		switch spec.Type {
		case "local":
			if spec.SbatchCommand != nil || spec.Resources != nil {
				return ExecutionConfig{}, fmt.Errorf("local executor %q cannot define sbatch_command or resources", name)
			}
		case "slurm":
			if err := spec.validateSlurm(); err != nil {
				return ExecutionConfig{}, fmt.Errorf("slurm executor %q: %w", name, err)
			}
		default:
			return ExecutionConfig{}, fmt.Errorf("executor %q type must be local or slurm", name)
		}
		execution.Executors[name] = ExecutorConfig{
			Type: spec.Type, sbatchCommand: spec.SbatchCommand, resources: spec.Resources,
		}
	}
	return execution, nil
}

func (spec executorSpec) validateSlurm() error {
	if !validCommand(spec.SbatchCommand) {
		return errors.New("sbatch_command must name a program and contain no NUL bytes")
	}
	if placeholder.MatchString(spec.SbatchCommand[0]) {
		return errors.New("sbatch_command program cannot contain resource placeholders")
	}
	used := make(map[string]bool, len(spec.Resources))
	for _, arg := range spec.SbatchCommand[1:] {
		for _, match := range placeholder.FindAllString(arg, -1) {
			if len(match) < 3 {
				return errors.New("invalid resource placeholder in sbatch_command")
			}
			name := match[1 : len(match)-1]
			if _, ok := spec.Resources[name]; !ok {
				return fmt.Errorf("undeclared resource %q in sbatch_command", name)
			}
			used[name] = true
		}
	}
	for name, limits := range spec.Resources {
		if !used[name] {
			return fmt.Errorf("resource %q must occur in sbatch_command", name)
		}
		if limits.Min == nil || limits.Max == nil || *limits.Min > *limits.Max {
			return fmt.Errorf("resource %q must have min and max with min <= max", name)
		}
		if limits.Default != nil && (*limits.Default < *limits.Min || *limits.Default > *limits.Max) {
			return fmt.Errorf("resource %q default is outside its range", name)
		}
	}
	return nil
}

// SubmissionCommand validates options and returns the expanded Slurm command
// prefix. A local executor accepts no options and returns a nil prefix.
func (e ExecutorConfig) SubmissionCommand(options map[string]json.RawMessage) ([]string, error) {
	for name := range options {
		if _, ok := e.resources[name]; !ok {
			return nil, fmt.Errorf("unknown resource option %q", name)
		}
	}
	if e.Type == "local" {
		return nil, nil
	}
	if e.Type != "slurm" || len(e.sbatchCommand) == 0 {
		return nil, errors.New("invalid executor configuration")
	}

	values := make(map[string]string, len(e.resources))
	for name, limits := range e.resources {
		value := limits.Default
		if raw, ok := options[name]; ok {
			value = nil
			if err := json.Unmarshal(raw, &value); err != nil || value == nil {
				return nil, fmt.Errorf("resource option %q must be an integer", name)
			}
		}
		if value == nil {
			return nil, fmt.Errorf("resource option %q is required", name)
		}
		if *value < *limits.Min || *value > *limits.Max {
			return nil, fmt.Errorf("resource option %q is outside its range [%d, %d]", name, *limits.Min, *limits.Max)
		}
		values[name] = strconv.FormatInt(*value, 10)
	}
	argv := make([]string, len(e.sbatchCommand))
	argv[0] = e.sbatchCommand[0]
	for i, arg := range e.sbatchCommand[1:] {
		argv[i+1] = placeholder.ReplaceAllStringFunc(arg, func(match string) string {
			return values[match[1:len(match)-1]]
		})
	}
	return argv, nil
}
