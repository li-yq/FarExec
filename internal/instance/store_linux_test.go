package instance

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"farexec/internal/rpc"
)

func testConfig(t *testing.T, root, workdir string) string {
	t.Helper()
	return fmt.Sprintf(`[server]
instructions = "unused.md"
discovery_extension = { ignored = true }
[instances]
metadata_storage = %q
workspace_mount = %q
[isolation]
type = "bwrap"
[execution]
default = "default-local"
[executors.default-local]
type = "local"
[executors.other]
type = "local"
`, root, workdir)
}

func writeConfig(t *testing.T, data string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "executor.toml")
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func testStore(t *testing.T, workdir string) (*Store, string, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "private", "store")
	config := writeConfig(t, testConfig(t, root, workdir))
	s, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	return s, root, config
}

func handle(t *testing.T, s *Store, method, params string) any {
	t.Helper()
	result, err := s.Handle(method, json.RawMessage(params))
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	return result
}

func TestConfig(t *testing.T) {
	_, root, config := testStore(t, "")
	s, execution, err := OpenWithExecution(config)
	if err != nil {
		t.Fatal(err)
	}
	if s.Workdir() != "/workspace" || execution.Default != "default-local" || execution.Executors["other"].Type != "local" {
		t.Fatal("unexpected configured executors or default workdir")
	}
	base := testConfig(t, root, "/workspace")
	for _, test := range []struct{ name, old, replacement string }{
		{"old root", "metadata_storage =", "root ="},
		{"old workdir", "workspace_mount =", "workdir ="},
		{"old workspace root", "[isolation]", "workspace_root = '/extra'\n[isolation]"},
		{"relative root", root, "private-relative"},
		{"relative workdir", `"/workspace"`, `"workspace"`},
		{"reserved mount", `"/workspace"`, `"/usr/data"`},
		{"root mount", `"/workspace"`, `"/"`},
		{"unknown isolation", `"bwrap"`, `"unknown"`},
		{"missing default", `default = "default-local"`, ""},
		{"unknown default", `default = "default-local"`, `default = "missing"`},
		{"unsupported backend", `type = "local"`, `type = "slurm"`},
		{"unknown field", `type = "local"`, `extra = true` + "\n" + `type = "local"`},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := Open(writeConfig(t, strings.Replace(base, test.old, test.replacement, 1)))
			if err == nil || strings.Contains(err.Error(), root) || strings.Contains(err.Error(), "private-relative") {
				t.Fatalf("expected a public configuration error, got %v", err)
			}
		})
	}
}

func TestWorkspaceConfig(t *testing.T) {
	base := t.TempDir()
	root, workspaces := filepath.Join(base, "instances"), filepath.Join(base, "workspaces")
	for _, tc := range []struct {
		name, workspaceRoot, workdir string
		share                        bool
	}{
		{"relative", "relative", "/workspace", false},
		{"equal", root, "/workspace", false},
		{"inside metadata", filepath.Join(root, "data"), "/workspace", false},
		{"contains metadata", base, "/workspace", false},
		{"share embedded layout", "", "/workspace", true},
		{"share overlaps workdir", workspaces, "/workspaces/child", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := strings.Replace(testConfig(t, root, tc.workdir), "[isolation]",
				fmt.Sprintf("workspace_storage = %q\nshare_workspaces = %t\n[isolation]", tc.workspaceRoot, tc.share), 1)
			if _, err := Open(writeConfig(t, cfg)); err == nil {
				t.Fatal("invalid workspace config was accepted")
			}
		})
	}
}

func TestSplitWorkspaceCreation(t *testing.T) {
	base := t.TempDir()
	root, workspaces := filepath.Join(base, "instances"), filepath.Join(base, "workspaces")
	cfg := strings.Replace(testConfig(t, root, "/workspace"), "[isolation]",
		fmt.Sprintf("workspace_storage = %q\n[isolation]", workspaces), 1)
	s, err := Open(writeConfig(t, cfg))
	if err != nil {
		t.Fatal(err)
	}
	handle(t, s, "instance.create", `{"name":"run"}`)
	if _, err := os.Stat(filepath.Join(root, "run", workspaceName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected embedded workspace: %v", err)
	}
	path := filepath.Join(workspaces, "run", "result")
	if err := os.WriteFile(path, []byte("data"), 0600); err != nil {
		t.Fatal(err)
	}
	jobs, err := s.JobInstanceDir("run", true)
	if err != nil || jobs != filepath.Join(root, "run", "jobs") {
		t.Fatalf("job directory = %q, %v", jobs, err)
	}
	handle(t, s, "instance.archive", `{"instance":"run"}`)
	if data, err := os.ReadFile(path); err != nil || string(data) != "data" {
		t.Fatalf("archived workspace data = %q, %v", data, err)
	}

	if err := os.Symlink(base, filepath.Join(workspaces, "occupied")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle("instance.create", json.RawMessage(`{"name":"occupied"}`)); err == nil {
		t.Fatal("existing workspace path was accepted")
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 2 {
		t.Fatalf("failed create left metadata behind: %v, %v", entries, err)
	}
}

func TestInstanceLifecycle(t *testing.T) {
	s, root, config := testStore(t, "/project/data")
	info := handle(t, s, "instance.create", `{"name":"Prep.v1-A_2","description":"original"}`).(record)
	if info != (record{Name: "Prep.v1-A_2", Description: "original", Workdir: "/project/data"}) {
		t.Fatalf("unexpected creation result: %+v", info)
	}
	if _, err := s.Handle("instance.create", json.RawMessage(`{"name":"Prep.v1-A_2"}`)); !errors.Is(err, errExists) {
		t.Fatalf("expected name conflict, got %v", err)
	}
	file := filepath.Join(root, info.Name, workspaceName, "data.txt")
	if err := os.WriteFile(file, []byte("persistent"), 0600); err != nil {
		t.Fatal(err)
	}
	s, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	updated := handle(t, s, "instance.update", `{"instance":"Prep.v1-A_2","description":""}`).(record)
	if updated.Description != "" || updated.Archived {
		t.Fatalf("unexpected update: %+v", updated)
	}
	handle(t, s, "instance.create", `{"name":"aaa"}`)
	active := handle(t, s, "instance.list", "").(instanceList).Instances
	if len(active) != 2 || active[0] != updated || active[1].Name != "aaa" {
		t.Fatalf("unexpected active list: %+v", active)
	}
	archived := handle(t, s, "instance.archive", `{"instance":"Prep.v1-A_2"}`).(record)
	if !archived.Archived || archived.Description != "" {
		t.Fatalf("unexpected archive: %+v", archived)
	}
	if again := handle(t, s, "instance.archive", `{"instance":"Prep.v1-A_2"}`); again != archived {
		t.Fatalf("unexpected repeated archive: %+v", again)
	}
	if _, err := s.Handle("instance.update", json.RawMessage(`{"instance":"Prep.v1-A_2","description":"new"}`)); !errors.Is(err, errArchived) {
		t.Fatalf("expected read-only archive error, got %v", err)
	}
	if _, _, err := s.Command(info.Name, "", []string{"true"}); !errors.Is(err, errArchived) {
		t.Fatalf("expected archived command rejection, got %v", err)
	}
	if got := handle(t, s, "instance.list", `{"archived":true}`).(instanceList).Instances; len(got) != 1 || got[0] != archived {
		t.Fatalf("unexpected archived list: %+v", got)
	}
	if got := handle(t, s, "instance.list", `{}`).(instanceList).Instances; len(got) != 1 || got[0].Name != "aaa" {
		t.Fatalf("unexpected active list: %+v", got)
	}
	if contents, err := os.ReadFile(file); err != nil || string(contents) != "persistent" {
		t.Fatalf("archive lost workspace contents: %q, %v", contents, err)
	}
}

func TestInstanceInvalidParams(t *testing.T) {
	s, _, _ := testStore(t, "")
	for _, name := range []string{"", ".", "..", "a/../b", "a/", "a@other", "a?x", "-x", "文字", "a\n"} {
		data, err := json.Marshal(map[string]string{"name": name})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Handle("instance.create", data); !errors.Is(err, errInvalidName) {
			t.Errorf("invalid name %q: %v", name, err)
		}
	}
	for _, params := range []string{`[]`, `null`, `{} {}`, `{"unknown":true}`, `{"archived":"true"}`} {
		if _, err := s.Handle("instance.list", json.RawMessage(params)); err == nil {
			t.Errorf("accepted invalid params %q", params)
		}
	}
	if _, err := s.Handle("instance.update", json.RawMessage(`{"instance":"a"}`)); err == nil {
		t.Error("accepted update without description")
	}
	if _, err := s.Handle("instance.other", nil); !errors.Is(err, rpc.ErrMethodNotFound) {
		t.Fatalf("expected unknown method, got %v", err)
	}
	if data, err := json.Marshal(handle(t, s, "instance.list", `{}`)); err != nil || string(data) != `{"instances":[]}` {
		t.Fatalf("unexpected empty response: %s, %v", data, err)
	}
}

func TestJobInstanceDirectories(t *testing.T) {
	s, root, _ := testStore(t, "")
	handle(t, s, "instance.create", `{"name":"z-active"}`)
	handle(t, s, "instance.create", `{"name":"a-archived"}`)
	archivedJobs, err := s.JobInstanceDir("a-archived", true)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(archivedJobs, "retained"), []byte("job"), 0600); err != nil {
		t.Fatal(err)
	}
	handle(t, s, "instance.archive", `{"instance":"a-archived"}`)
	if err := os.Mkdir(filepath.Join(root, "missing-metadata"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("z-active", filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	names, err := s.JobInstances()
	if err != nil || !slices.Equal(names, []string{"a-archived", "z-active"}) {
		t.Fatalf("job instances %v, error %v", names, err)
	}
	for _, tc := range []struct {
		name     string
		writable bool
		err      error
	}{
		{"z-active", true, nil},
		{"a-archived", false, nil},
		{"a-archived", true, errArchived},
		{"missing", false, errNotFound},
		{"missing-metadata", false, errNotFound},
		{"../outside", false, errInvalidName},
	} {
		dir, err := s.JobInstanceDir(tc.name, tc.writable)
		if !errors.Is(err, tc.err) {
			t.Fatalf("job directory for %q: %v, want %v", tc.name, err, tc.err)
		}
		if tc.err == nil && dir != filepath.Join(root, tc.name, jobsName) {
			t.Fatalf("job instance directory %q for %q", dir, tc.name)
		}
	}
	if contents, err := os.ReadFile(filepath.Join(archivedJobs, "retained")); err != nil || string(contents) != "job" {
		t.Fatalf("archived job contents %q, error %v", contents, err)
	}
	if _, err := s.JobInstanceDir("alias", false); err == nil {
		t.Fatal("followed instance symlink")
	}
	handle(t, s, "instance.create", `{"name":"unused"}`)
	dir, err := s.JobInstanceDir("unused", false)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(archivedJobs, dir); err != nil {
		t.Fatalf("read-only lookup created storage, or returned an invalid path: %v", err)
	}
	if _, err := s.JobInstanceDir("unused", true); err == nil {
		t.Fatal("followed jobs directory symlink")
	}
}

func TestInstanceConcurrentCreate(t *testing.T) {
	s, _, config := testStore(t, "")
	other, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	const attempts = 12
	results := make(chan error, attempts)
	var group sync.WaitGroup
	for i := range attempts {
		group.Go(func() {
			store := []*Store{s, other}[i%2]
			_, err := store.Handle("instance.create", json.RawMessage(`{"name":"same"}`))
			results <- err
		})
	}
	group.Wait()
	close(results)
	created := 0
	for err := range results {
		if err == nil {
			created++
		} else if !errors.Is(err, errExists) {
			t.Error(err)
		}
	}
	if got := handle(t, other, "instance.list", `{}`).(instanceList).Instances; created != 1 || len(got) != 1 || got[0].Name != "same" {
		t.Fatalf("%d creations, list %+v", created, got)
	}
}

func TestInstanceRejectsSymlinks(t *testing.T) {
	s, root, _ := testStore(t, "")
	link := filepath.Join(t.TempDir(), "root-link")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(writeConfig(t, testConfig(t, filepath.Join(link, "inside"), ""))); err == nil || strings.Contains(err.Error(), link) {
		t.Fatalf("expected safe root symlink error, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "inside")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("followed root symlink: %v", err)
	}
	handle(t, s, "instance.create", `{"name":"original"}`)
	if err := os.Symlink("original", filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle("instance.archive", json.RawMessage(`{"instance":"alias"}`)); err == nil {
		t.Fatal("followed instance symlink")
	}
	if got := handle(t, s, "instance.list", `{}`).(instanceList).Instances; len(got) != 1 || got[0].Name != "original" {
		t.Fatalf("listed an instance alias or changed original: %+v", got)
	}
	workspace := filepath.Join(root, "original", workspaceName)
	if err := os.Remove(workspace); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), workspace); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Command("original", "", []string{"true"}); err == nil || !strings.Contains(err.Error(), "workspace") || strings.Contains(err.Error(), root) {
		t.Fatalf("expected safe workspace symlink error, got %v", err)
	}
	metadata := filepath.Join(root, "original", metadataName)
	target := filepath.Join(t.TempDir(), "private.json")
	if err := os.Rename(metadata, target); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, metadata); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle("instance.list", nil); err == nil || strings.Contains(err.Error(), target) {
		t.Fatalf("expected safe metadata symlink error, got %v", err)
	}
}

func TestInstanceArchiveAcrossProcesses(t *testing.T) {
	s, _, config := testStore(t, "")
	handle(t, s, "instance.create", `{"name":"active"}`)
	path := t.TempDir()
	if err := os.WriteFile(filepath.Join(path, "bwrap"), []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", path)
	_, first, err := s.Command("active", "", []string{"true"})
	if err != nil {
		t.Fatal(err)
	}
	defer first()
	_, second, err := s.Command("active", "/tmp", []string{"true"})
	if err != nil {
		t.Fatal(err)
	}
	defer second()
	if _, _, err := s.Command("active", "relative", []string{"true"}); err == nil {
		t.Fatal("accepted relative command workdir")
	}
	handle(t, s, "instance.update", `{"instance":"active","description":"updated while active"}`)
	first()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestInstanceArchiveProcess$", "-test.timeout=10s")
	cmd.Env = append(os.Environ(), "FAREXEC_INSTANCE_TEST_LOCK="+config)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("archive from second process: %s (%v)", out, err)
	}
	second()
	archived := handle(t, s, "instance.archive", `{"instance":"active"}`).(record)
	if !archived.Archived || archived.Description != "updated while active" {
		t.Fatalf("unexpected archive after releasing both locks: %+v", archived)
	}
}

func TestInstanceArchiveProcess(t *testing.T) {
	config := os.Getenv("FAREXEC_INSTANCE_TEST_LOCK")
	if config == "" {
		t.Skip("archive subprocess helper")
	}
	s, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle("instance.archive", json.RawMessage(`{"instance":"active"}`)); !errors.Is(err, errBusy) {
		t.Fatalf("expected an active execution to block archival, got %v", err)
	}
}
