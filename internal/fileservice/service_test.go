package fileservice

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"farexec/internal/rpc"
)

func TestHelperOutcomes(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		mode      string
		mutates   bool
		wantError rpc.PublicError
	}{
		{"success", true, ""},
		{"domain", true, "file version conflict"},
		{"malformed", true, "invalid file helper response. The outcome of the operation is unknown"},
		{"failed", true, "sandbox file helper failed. The outcome of the operation is unknown"},
		{"failed", false, "sandbox file helper failed"},
		{"oversized", true, "file helper response is too large. The outcome of the operation is unknown"},
		{"timeout", true, "file operation timed out. The outcome of the operation is unknown"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			deadline := 5 * time.Second
			if tc.mode == "timeout" {
				deadline = 250 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), deadline)
			defer cancel()
			cmd := exec.Command(binary, "-test.run=^TestFileServiceProcess$", "--", tc.mode)
			result, err := run(ctx, cmd, nil, tc.mutates)
			if tc.wantError == "" {
				if err != nil || string(result) != `{"version":"demo"}` {
					t.Fatalf("result = %s, error = %v", result, err)
				}
			} else if !errors.Is(err, tc.wantError) {
				t.Fatalf("error = %v, want %q", err, tc.wantError)
			}
		})
	}
	cmd := exec.Command(filepath.Join(t.TempDir(), "missing"))
	if _, err := run(t.Context(), cmd, nil, true); !errors.Is(err, rpc.PublicError("cannot start sandbox file helper")) {
		t.Fatalf("start failure: %v", err)
	}
}

func TestFileServiceProcess(t *testing.T) {
	if len(os.Args) < 3 || os.Args[len(os.Args)-2] != "--" {
		t.Skip("file service subprocess helper")
	}
	switch os.Args[len(os.Args)-1] {
	case "success":
		fmt.Print(`{"result":{"version":"demo"}}`)
	case "domain":
		fmt.Print(`{"error":"file version conflict"}`)
	case "malformed":
		fmt.Print(`{"result":`)
	case "failed":
		fmt.Fprintln(os.Stderr, "private sandbox diagnostics")
		os.Exit(1)
	case "oversized":
		chunk := strings.Repeat(" ", 64<<10)
		for range maxOutput/len(chunk) + 1 {
			if _, err := os.Stdout.WriteString(chunk); err != nil {
				break
			}
		}
	case "timeout":
		time.Sleep(time.Hour)
	}
	os.Exit(0)
}
