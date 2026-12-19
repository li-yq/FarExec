package gateway

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"time"

	"farexec/internal/resource"
	"farexec/internal/transport"
	"github.com/pelletier/go-toml/v2"
)

const (
	defaultRequestTimeout = 15 * time.Second
	defaultSubmitTimeout  = 45 * time.Second
	defaultPollWait       = 5 * time.Second
	defaultYieldTime      = 10 * time.Second
	defaultMaxYieldTime   = 5 * time.Minute
)

type remoteConfig struct {
	Transport   string   `toml:"transport"`
	Command     []string `toml:"command"`
	Escape      string   `toml:"escape"`
	Description string   `toml:"description"`
}

type config struct {
	Remotes map[string]remoteConfig `toml:"remotes"`
	RPC     struct {
		SubmitTimeoutMS  *int64 `toml:"submit_timeout_ms"`
		RequestTimeoutMS *int64 `toml:"request_timeout_ms"`
		PollWaitMS       *int64 `toml:"poll_wait_ms"`
	} `toml:"rpc"`
	Tools struct {
		DefaultYieldTimeMS *int64 `toml:"default_yield_time_ms"`
		MaxYieldTimeMS     *int64 `toml:"max_yield_time_ms"`
	} `toml:"tools"`
	Transfer struct {
		LocalRoots []string `toml:"local_roots"`
	} `toml:"transfer"`
	pollWait, defaultYield, maxYield, submitTimeout time.Duration
}

func readConfig(path string, dst any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := toml.Unmarshal(data, dst); err != nil {
		return fmt.Errorf("parse config %q: %w", path, err)
	}
	return nil
}

func loadConfig(path string) (config, time.Duration, error) {
	var cfg config
	if err := readConfig(path, &cfg); err != nil {
		return cfg, 0, err
	}
	for alias, remote := range cfg.Remotes {
		u, err := parseTarget("remote://" + alias)
		if err != nil || u.Remote != alias {
			return cfg, 0, fmt.Errorf("invalid remote alias %q", alias)
		}
		if remote.Transport != "" && remote.Transport != "command" {
			return cfg, 0, fmt.Errorf("remote %q: transport must be command", alias)
		}
		if remote.Escape != "none" && remote.Escape != "posix" {
			return cfg, 0, fmt.Errorf("remote %q: escape must be none or posix", alias)
		}
		if _, err := transport.Command(remote.Command, remote.Escape); err != nil {
			return cfg, 0, fmt.Errorf("remote %q: invalid command prefix", alias)
		}
	}
	for i, root := range cfg.Transfer.LocalRoots {
		if !filepath.IsAbs(root) || strings.ContainsRune(root, 0) || hasParentSegment(root) {
			return cfg, 0, fmt.Errorf("transfer.local_roots[%d] must be an absolute path without NUL or '..'", i)
		}
	}
	timeout, err := durationSetting("rpc.request_timeout_ms", cfg.RPC.RequestTimeoutMS, defaultRequestTimeout, 1)
	if err != nil {
		return cfg, 0, err
	}
	for _, setting := range []struct {
		name     string
		ms       *int64
		fallback time.Duration
		minMS    int64
		out      *time.Duration
	}{
		{"rpc.submit_timeout_ms", cfg.RPC.SubmitTimeoutMS, defaultSubmitTimeout, 1, &cfg.submitTimeout},
		{"rpc.poll_wait_ms", cfg.RPC.PollWaitMS, defaultPollWait, 1, &cfg.pollWait},
		{"tools.default_yield_time_ms", cfg.Tools.DefaultYieldTimeMS, defaultYieldTime, 0, &cfg.defaultYield},
		{"tools.max_yield_time_ms", cfg.Tools.MaxYieldTimeMS, defaultMaxYieldTime, 0, &cfg.maxYield},
	} {
		*setting.out, err = durationSetting(setting.name, setting.ms, setting.fallback, setting.minMS)
		if err != nil {
			return cfg, 0, err
		}
	}
	return cfg, timeout, nil
}

func durationSetting(name string, ms *int64, fallback time.Duration, minMS int64) (time.Duration, error) {
	if ms == nil {
		return fallback, nil
	}
	if *ms < minMS || *ms > math.MaxInt64/int64(time.Millisecond) {
		return 0, fmt.Errorf("%s must be a duration in milliseconds of at least %d within the supported range", name, minMS)
	}
	return time.Duration(*ms) * time.Millisecond, nil
}

func hasParentSegment(name string) bool {
	for part := range strings.SplitSeq(name, "/") {
		if part == ".." {
			return true
		}
	}
	return false
}

func parseTarget(raw string) (resource.URI, error) {
	u, err := resource.Parse(raw)
	if err != nil || u.Remote == "" || u.Instance != "" || u.Path != "" || u.String() != raw {
		return resource.URI{}, errors.New("target must be a remote URI such as remote://alpha")
	}
	return u, nil
}
