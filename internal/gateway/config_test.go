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
		{name: "empty", wantTimeout: defaultRequestTimeout},
		{name: "posix", input: "[remotes.alpha]\ncommand = ['ssh', '-T', 'alpha', 'farexec']\nescape = 'posix'\n[rpc]\nrequest_timeout_ms = 25", wantTimeout: 25 * time.Millisecond},
		{name: "escape required", input: "[remotes.alpha]\ncommand = ['farexec']", wantError: "escape"},
		{name: "escape invalid", input: "[remotes.alpha]\ncommand = ['farexec']\nescape = 'shell'", wantError: "escape"},
		{name: "prefix required", input: "[remotes.alpha]\nescape = 'none'", wantError: "command prefix"},
		{name: "alias invalid", input: "[remotes.Alpha]\ncommand = ['farexec']\nescape = 'none'", wantError: "alias"},
		{name: "timeout invalid", input: "[rpc]\nrequest_timeout_ms = 0", wantError: "request_timeout_ms"},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.toml")
			if err := os.WriteFile(path, []byte(test.input), 0600); err != nil {
				t.Fatal(err)
			}
			_, timeout, err := loadConfig(path)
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
