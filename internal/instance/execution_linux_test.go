package instance

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const exampleIsolation = `command = [
    "bwrap", "--unshare-all", "--die-with-parent", "--new-session",
    "--ro-bind", "/data/rootfs", "/",
    "--proc", "/proc", "--dev", "/dev", "--tmpfs", "/tmp",
    "--clearenv", "--setenv", "HOME", "/workspace",
    "--setenv", "PATH", "/usr/bin:/bin",
]`

const exampleBatch = `
[executors.batch]
type = "slurm"
sbatch_command = [
    "sbatch", "--partition=cpu",
    "--cpus-per-task={cpus}", "--mem={memory_mb}M", "--time={minutes}",
]

[executors.batch.resources]
cpus = { default = 1, min = 1, max = 32 }
memory_mb = { default = 4096, min = 512, max = 65536 }
minutes = { default = 60, min = 1, max = 1440 }
`

func TestExecutionConfigExample(t *testing.T) {
	base := testConfig(t, filepath.Join(t.TempDir(), "instances"), "/workspace")
	base = strings.ReplaceAll(base, "default-local", "local")
	base = strings.Replace(base, `type = "bwrap"`, `type = "bwrap"`+"\n"+exampleIsolation, 1)
	_, cfg, err := OpenWithExecution(writeConfig(t, base+exampleBatch))
	if err != nil {
		t.Fatal(err)
	}
	local, batch := cfg.Executors["local"], cfg.Executors["batch"]
	if cfg.Default != "local" || local.Type != "local" || batch.Type != "slurm" {
		t.Fatalf("unexpected execution config %+v", cfg)
	}
	want := []string{"sbatch", "--partition=cpu", "--cpus-per-task=4", "--mem=4096M", "--time=60"}
	cmd, err := batch.SubmissionCommand(map[string]json.RawMessage{"cpus": []byte("4")})
	if err != nil || !slices.Equal(cmd, want) {
		t.Fatalf("submission command %q, want %q, error %v", cmd, want, err)
	}
	cmd[0] = "modified"
	want[2] = "--cpus-per-task=1"
	cmd, err = batch.SubmissionCommand(nil)
	if err != nil || !slices.Equal(cmd, want) {
		t.Fatalf("default submission command %q, want %q, error %v", cmd, want, err)
	}
	if cmd, err := local.SubmissionCommand(nil); cmd != nil || err != nil {
		t.Fatalf("local submission command %q, error %v", cmd, err)
	}
	if _, err := local.SubmissionCommand(map[string]json.RawMessage{"cpus": []byte("4")}); err == nil {
		t.Fatal("local executor accepted an option")
	}
}

func TestExecutionResourceOptions(t *testing.T) {
	base := testConfig(t, filepath.Join(t.TempDir(), "instances"), "")
	batch := strings.Replace(exampleBatch, "default = 1, min = 1", "min = 0", 1)
	batch = strings.Replace(batch, "--cpus-per-task={cpus}", "--cpus-per-task={cpus} {cpus}", 1)
	_, cfg, err := OpenWithExecution(writeConfig(t, base+batch))
	if err != nil {
		t.Fatal(err)
	}
	backend := cfg.Executors["batch"]
	if _, err := backend.SubmissionCommand(nil); err == nil {
		t.Fatal("accepted a missing required option")
	}
	for _, input := range []string{`"4"`, `4.0`, `4e0`, `null`, `true`, `[]`, `{}`, `-1`, `33`, `9223372036854775808`, `4 --time=300`} {
		if _, err := backend.SubmissionCommand(map[string]json.RawMessage{"cpus": []byte(input)}); err == nil {
			t.Errorf("accepted invalid value %q", input)
		}
	}
	options := map[string]json.RawMessage{"cpus": []byte(" -0 "), "extra": []byte("1")}
	if _, err := backend.SubmissionCommand(options); err == nil {
		t.Fatal("accepted an undeclared resource option")
	}
	delete(options, "extra")
	cmd, err := backend.SubmissionCommand(options)
	if err != nil || cmd[2] != "--cpus-per-task=0 0" {
		t.Fatalf("integer substitution did not preserve the argument, got %q (%v)", cmd, err)
	}
}

func TestExecutionConfigValidation(t *testing.T) {
	base := testConfig(t, filepath.Join(t.TempDir(), "instances"), "") + exampleBatch
	for _, tc := range []struct{ name, from, to string }{
		{"empty sandbox command", `type = "bwrap"`, "type = \"bwrap\"\ncommand = []"},
		{"NUL sandbox argument", `type = "bwrap"`, "type = \"bwrap\"\ncommand = [\"bwrap\", \"\\u0000\"]"},
		{"local submit command", `type = "local"`, "type = \"local\"\nsbatch_command = [\"sbatch\"]"},
		{"empty Slurm program", `"sbatch"`, `""`},
		{"unsafe executor name", `executors.batch`, `executors."../batch"`},
		{"placeholder executable", `"sbatch"`, `"{cpus}"`},
		{"undeclared resource", "{cpus}", "{gpu}"},
		{"unmatched brace", "{cpus}", "{cpus"},
		{"nested braces", "{cpus}", "{{cpus}}"},
		{"unused resource", "{cpus}", "1"},
		{"missing bound", "min = 1, max = 32", "max = 32"},
		{"inverted bounds", "min = 1, max = 32", "min = 32, max = 1"},
		{"default outside range", "default = 1, min = 1", "default = 0, min = 1"},
		{"noninteger bound", "min = 1, max = 32", "min = 1.5, max = 32"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := OpenWithExecution(writeConfig(t, strings.ReplaceAll(base, tc.from, tc.to)))
			if err == nil {
				t.Fatal("accepted invalid configuration")
			}
		})
	}
}
