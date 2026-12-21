package gateway

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadConfig(t *testing.T) {
	for _, test := range []struct {
		name, input, wantError string
		wantTimeout            time.Duration
	}{
		{name: "empty"},
		{name: "missing transport", input: "[remotes.alpha]\ncommand = ['farexec']\nescape = 'none'", wantError: "transport"},
		{name: "empty transport", input: "[remotes.alpha]\ntransport = ''\ncommand = ['farexec']\nescape = 'none'", wantError: "transport"},
		{name: "posix", input: "[remotes.alpha]\ntransport = 'command'\ncommand = ['ssh', '-T', 'alpha', 'farexec']\nescape = 'posix'\n[rpc]\nrequest_timeout_ms = 25", wantTimeout: 25 * time.Millisecond},
		{name: "escape required", input: "[remotes.alpha]\ntransport = 'command'\ncommand = ['farexec']", wantError: "escape"},
		{name: "escape invalid", input: "[remotes.alpha]\ntransport = 'command'\ncommand = ['farexec']\nescape = 'shell'", wantError: "escape"},
		{name: "prefix required", input: "[remotes.alpha]\ntransport = 'command'\nescape = 'none'", wantError: "command prefix"},
		{name: "alias invalid", input: "[remotes.Alpha]\ntransport = 'command'\ncommand = ['farexec']\nescape = 'none'", wantError: "alias"},
		{name: "timeout invalid", input: "[rpc]\nrequest_timeout_ms = 0", wantError: "request_timeout_ms"},
		{name: "poll wait invalid", input: "[rpc]\npoll_wait_ms = 0", wantError: "poll_wait_ms"},
		{name: "default yield invalid", input: "[tools]\ndefault_yield_time_ms = -1", wantError: "default_yield_time_ms"},
		{name: "max yield overflow", input: "[tools]\nmax_yield_time_ms = 9223372036854775807", wantError: "max_yield_time_ms"},
		{name: "relative local root", input: "[transfer]\nlocal_roots = ['relative']", wantError: "transfer.local_roots"},
		{name: "dotdot local root", input: "[transfer]\nlocal_roots = ['/data/../etc']", wantError: "transfer.local_roots"},
		{name: "local root with NUL", input: `[transfer]
local_roots = ["/data/\u0000"]`, wantError: "transfer.local_roots"},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.toml")
			if err := os.WriteFile(path, []byte(test.input), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, timeout, err := loadConfig(path)
			if cfg.submitTimeout != 0 {
				t.Fatal("unexpected default submission timeout")
			}
			if test.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantError) {
					t.Fatalf("expected %q error, got %v", test.wantError, err)
				}
			} else if err != nil || timeout != test.wantTimeout {
				t.Fatalf("expected timeout %v, got %v, %v", test.wantTimeout, timeout, err)
			}
		})
	}
}

func TestLoadTransferRoots(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("[transfer]\nlocal_roots = ['/absolute/path']"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, _, err := loadConfig(path)
	if err != nil || len(cfg.Transfer.LocalRoots) != 1 || cfg.Transfer.LocalRoots[0] != "/absolute/path" {
		t.Fatalf("unexpected local roots: %v, %v", cfg.Transfer.LocalRoots, err)
	}
}

func TestLoadPollingSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	input := "[rpc]\nrequest_timeout_ms = 350\npoll_wait_ms = 200\n[tools]\ndefault_yield_time_ms = 0\nmax_yield_time_ms = 500"
	if err := os.WriteFile(path, []byte(input), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, timeout, err := loadConfig(path)
	if err != nil || timeout != 350*time.Millisecond || cfg.pollWait != 200*time.Millisecond || cfg.defaultYield != 0 || cfg.maxYield != 500*time.Millisecond {
		t.Fatalf("unexpected wait settings: %+v timeout=%v err=%v", cfg, timeout, err)
	}
}

func TestSocketConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "gateway.toml")
	if err := os.WriteFile(filepath.Join(dir, "token"), []byte("fixture-credential\n"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		config string
		valid  bool
	}{
		{"transport = 'socket'\nurl = 'http://127.0.0.1:8123'\ntoken_file = './token'", true},
		{"transport = 'socket'\nurl = 'unix:///private/farexec.sock'", true},
		{"transport = 'socket'\nurl = 'unix:///private/farexec.sock'\nescape = ''", false},
		{"transport = 'socket'\nurl = 'http://127.0.0.1:8123'\ncommand = []", false},
		{"transport = 'socket'\nurl = 'http://127.0.0.1:8123'\ntoken = 'fixture-credential'\ntoken_file = './token'", false},
		{"transport = 'socket'\nurl = 'http://user:fixture-credential@127.0.0.1:8123'", false},
		{"transport = 'socket'\nurl = 'http://127.0.0.1:8123/api'", false},
		{"transport = 'socket'\nurl = 'http://127.0.0.1:8123'\ntoken = ''", false},
		{"transport = 'command'\ncommand = ['farexec']\nescape = 'none'\nurl = 'http://127.0.0.1:8123'", false},
	} {
		if err := os.WriteFile(path, []byte("[remotes.alpha]\n"+test.config), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, _, err := loadConfig(path)
		if test.valid {
			if err != nil || cfg.Remotes["alpha"].socket == nil {
				t.Fatalf("valid socket configuration rejected: %v", err)
			}
		} else if err == nil || strings.Contains(err.Error(), "fixture-credential") {
			t.Fatalf("expected redacted configuration error: %v", err)
		}
	}
}
