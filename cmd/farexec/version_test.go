package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
)

func TestVersionString(t *testing.T) {
	info := &debug.BuildInfo{
		Main: debug.Module{Version: "v1.2.3"},
		Settings: []debug.BuildSetting{
			{Key: "vcs.revision", Value: "abc123"},
			{Key: "vcs.modified", Value: "true"},
		},
	}
	if got, want := versionString(info), "farexec v1.2.3 commit=abc123 dirty=true"; got != want {
		t.Fatalf("version = %q, want %q", got, want)
	}
	if got, want := versionString(nil), "farexec (devel) commit=unknown dirty=unknown"; got != want {
		t.Fatalf("version without build info = %q, want %q", got, want)
	}
}

func TestVersionCommand(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	direct := exec.CommandContext(t.Context(), binary, "version")
	want, err := direct.Output()
	if err != nil || !strings.HasPrefix(string(want), "farexec ") {
		t.Fatalf("version output = %q, err = %v", want, err)
	}

	wrapped := exec.CommandContext(t.Context(), binary, "wrapper", "--config", filepath.Join(t.TempDir(), "missing.toml"))
	wrapped.Env = append(os.Environ(), "SSH_ORIGINAL_COMMAND=farexec version")
	got, err := wrapped.Output()
	if err != nil || string(got) != string(want) {
		t.Fatalf("wrapper version = %q, err = %v, want %q", got, err, want)
	}

	unexpected := exec.CommandContext(t.Context(), binary, "version", "extra")
	if err := unexpected.Run(); err == nil {
		t.Fatal("version accepted an unexpected argument")
	}
}
