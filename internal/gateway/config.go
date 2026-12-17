package gateway

import (
	"errors"
	"fmt"
	"math"
	"os"
	"time"

	"farexec/internal/resource"
	"farexec/internal/transport"
	"github.com/pelletier/go-toml/v2"
)

const defaultRequestTimeout = 15 * time.Second

type remoteConfig struct {
	Transport   string   `toml:"transport"`
	Command     []string `toml:"command"`
	Escape      string   `toml:"escape"`
	Description string   `toml:"description"`
}

type config struct {
	Remotes map[string]remoteConfig `toml:"remotes"`
	RPC     struct {
		RequestTimeoutMS *int64 `toml:"request_timeout_ms"`
	} `toml:"rpc"`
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
	timeout := defaultRequestTimeout
	if ms := cfg.RPC.RequestTimeoutMS; ms != nil {
		if *ms <= 0 || *ms > math.MaxInt64/int64(time.Millisecond) {
			return cfg, 0, errors.New("rpc.request_timeout_ms must be a positive duration in milliseconds")
		}
		timeout = time.Duration(*ms) * time.Millisecond
	}
	return cfg, timeout, nil
}

func parseTarget(raw string) (resource.URI, error) {
	u, err := resource.Parse(raw)
	if err != nil || u.Remote == "" || u.Instance != "" || u.Path != "" || u.String() != raw {
		return resource.URI{}, errors.New("target must be a remote URI such as remote://alpha")
	}
	return u, nil
}
