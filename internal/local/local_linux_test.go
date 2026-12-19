package local

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"farexec/internal/jobs"
	"farexec/internal/rpc"
	"golang.org/x/sys/unix"
)

type testStore struct {
	command  func(name, workdir string, argv []string) *exec.Cmd
	releases atomic.Int32
}

func (s *testStore) Command(name, workdir string, argv []string) (*exec.Cmd, func(), error) {
	if s.command != nil {
		return s.command(name, workdir, argv), func() { s.releases.Add(1) }, nil
	}
	return helperCommand(argv[2]), func() { s.releases.Add(1) }, nil
}

func helperCommand(mode string) *exec.Cmd {
	cmd := exec.Command(os.Args[0], "-test.run=^TestLocalHelperProcess$", "--", mode)
	cmd.Env = append(os.Environ(), "FAREXEC_LOCAL_HELPER=1")
	return cmd
}

func TestLocalHelperProcess(t *testing.T) {
	if os.Getenv("FAREXEC_LOCAL_HELPER") != "1" {
		return
	}
	switch os.Args[len(os.Args)-1] {
	case "staged":
		_, _ = fmt.Fprint(os.Stdout, "ready\n")
		var gate [1]byte
		if _, err := io.ReadFull(os.Stdin, gate[:]); err != nil {
			os.Exit(90)
		}
		_, _ = fmt.Fprint(os.Stderr, "done 世界\n")
		os.Exit(7)
	case "blocked":
		_, _ = fmt.Fprint(os.Stdout, "ready\n")
		time.Sleep(time.Hour)
	case "empty":
		os.Exit(0)
	}
	os.Exit(91)
}

type testManager struct {
	*Backend
	rpc *jobs.Manager
}

func newManager(store commandStore) *testManager {
	backend := New(store)
	return &testManager{backend, jobs.NewManager("alias", map[string]jobs.Backend{"alias": backend}, false)}
}

type listResult struct {
	Jobs       []jobs.Snapshot `json:"jobs"`
	NextCursor string          `json:"next_cursor"`
}

func call[T any](t *testing.T, m *testManager, method string, params any) T {
	t.Helper()
	raw, err := json.Marshal(params)
	if err != nil {
		t.Fatal(err)
	}
	result, err := m.rpc.Handle(t.Context(), method, raw)
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	if typed, ok := result.(T); ok {
		return typed
	}
	raw, err = json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	var typed T
	if err := json.Unmarshal(raw, &typed); err != nil {
		t.Fatal(err)
	}
	return typed
}

func pollArgs(s jobs.Snapshot, cursor string, waitMS int, waitFor string) map[string]any {
	return map[string]any{
		"instance": s.Instance, "job_id": s.JobID, "cursor": cursor,
		"wait_ms": waitMS, "wait_for": waitFor,
	}
}

func finishJob(t *testing.T, m *testManager, s jobs.Snapshot, cursor string) jobs.Snapshot {
	t.Helper()
	var output strings.Builder
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		result := call[jobs.Snapshot](t, m, "exec.poll", pollArgs(s, cursor, 100, "completion"))
		output.WriteString(result.Output)
		if result.Status != jobs.Running && result.OutputEOF {
			result.Output = output.String()
			return result
		}
		cursor = result.NextCursor
	}
	t.Fatalf("job did not finish: %+v", s)
	return jobs.Snapshot{}
}

func assertPublicError(t *testing.T, m *testManager, method, raw, want string) {
	t.Helper()
	_, err := m.rpc.Handle(t.Context(), method, json.RawMessage(raw))
	var public rpc.PublicError
	if !errors.As(err, &public) || !strings.Contains(public.Error(), want) {
		t.Fatalf("%s %s: error = %v, want PublicError containing %q", method, raw, err, want)
	}
}

func TestLocalPollWaitAndResume(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	store := &testStore{command: func(name, workdir string, argv []string) *exec.Cmd {
		if name != "run" || workdir != "/workspace/sub" || !slices.Equal(argv, []string{"/bin/bash", "-c", "staged"}) {
			t.Fatalf("Command(%q, %q, %q)", name, workdir, argv)
		}
		cmd := helperCommand("staged")
		cmd.Stdin = reader
		return cmd
	}}
	m := newManager(store)
	defer m.Close()
	start := call[jobs.Snapshot](t, m, "exec.start", map[string]any{
		"instance": "run", "command": "staged", "workdir": "/workspace/sub", "executor": "alias", "options": map[string]any{},
	})
	if start.Status != jobs.Running || start.Output != "" || start.NextCursor != "0" || start.OutputEOF || start.ExitCode != nil || !strings.HasPrefix(start.JobID, "j-") {
		t.Fatalf("invalid receipt: %+v", start)
	}
	ready := call[jobs.Snapshot](t, m, "exec.poll", pollArgs(start, "0", 5000, "output"))
	if ready.Status != jobs.Running || ready.Output != "ready\n" || ready.NextCursor != "6" || ready.OutputEOF {
		t.Fatalf("invalid output poll: %+v", ready)
	}
	p := pollArgs(start, "0", 30, "completion")
	before := time.Now()
	waited := call[jobs.Snapshot](t, m, "exec.poll", p)
	if time.Since(before) < 20*time.Millisecond || waited.Status != jobs.Running || waited.Output != ready.Output || waited.NextCursor != ready.NextCursor {
		t.Fatalf("completion poll returned early or advanced past delivered bytes: %+v", waited)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	raw, err := json.Marshal(pollArgs(start, ready.NextCursor, 5000, "completion"))
	if err != nil {
		t.Fatal(err)
	}
	pollErr := make(chan error, 1)
	go func() {
		_, err := m.rpc.Handle(ctx, "exec.poll", raw)
		pollErr <- err
	}()
	if page := call[listResult](t, m, "exec.list", map[string]any{"instance": "run", "status": "running"}); len(page.Jobs) != 1 || page.Jobs[0].Executor != "alias" {
		t.Fatalf("list while waiting: %+v", page)
	}
	cancel()
	select {
	case err := <-pollErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("poll cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("poll did not honor its context")
	}
	if store.releases.Load() != 0 {
		t.Fatal("released an active job")
	}
	if _, err := writer.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	terminal := finishJob(t, m, start, ready.NextCursor)
	if terminal.Status != jobs.Exited || terminal.ExitCode == nil || *terminal.ExitCode != 7 || terminal.Output != "done 世界\n" || terminal.CancelRequested || store.releases.Load() != 1 {
		t.Fatalf("wrong terminal snapshot: %+v (releases=%d)", terminal, store.releases.Load())
	}
	if eof := call[jobs.Snapshot](t, m, "exec.poll", pollArgs(start, terminal.NextCursor, 0, "")); !eof.OutputEOF || eof.Output != "" || eof.NextCursor != terminal.NextCursor {
		t.Fatalf("poll at EOF: %+v", eof)
	}
}

func TestLocalStopAndReap(t *testing.T) {
	store := &testStore{}
	m := newManager(store)
	defer m.Close()
	start := func(extra map[string]any) jobs.Snapshot {
		t.Helper()
		extra["instance"], extra["command"] = "run", "blocked"
		return call[jobs.Snapshot](t, m, "exec.start", extra)
	}
	pid := func(s jobs.Snapshot) int {
		t.Helper()
		j, err := m.lookup(jobs.JobParams{Instance: s.Instance, JobID: s.JobID})
		if err != nil {
			t.Fatal(err)
		}
		j.mu.Lock()
		defer j.mu.Unlock()
		return j.cmd.Process.Pid
	}
	assertReaped := func(pid int) {
		t.Helper()
		var state unix.WaitStatus
		if child, err := unix.Wait4(pid, &state, unix.WNOHANG, nil); !errors.Is(err, unix.ECHILD) {
			t.Fatalf("job PID %d: Wait4 = (%d, %v), want reaped child", pid, child, err)
		}
	}

	job := start(map[string]any{})
	jobPID := pid(job)
	ready := call[jobs.Snapshot](t, m, "exec.poll", pollArgs(job, "0", 5000, "output"))
	if ready.Output != "ready\n" {
		t.Fatalf("job did not start: %+v", ready)
	}
	member := helperCommand("blocked")
	member.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: jobPID}
	if err := member.Start(); err != nil {
		t.Fatal(err)
	}
	memberDone := make(chan error, 1)
	go func() { memberDone <- member.Wait() }()
	defer member.Process.Kill()
	for range 2 {
		ack := call[jobs.Snapshot](t, m, "exec.cancel", jobs.JobParams{Instance: job.Instance, JobID: job.JobID})
		if !ack.CancelRequested || ack.Output != "" || ack.NextCursor != "0" || ack.Status != jobs.Running && ack.Status != jobs.Cancelled {
			t.Fatalf("cancel acknowledgement: %+v", ack)
		}
	}
	if final := finishJob(t, m, job, ready.NextCursor); final.Status != jobs.Cancelled || !final.CancelRequested || final.Output != "" {
		t.Fatalf("cancelled job: %+v", final)
	}
	assertReaped(jobPID)
	select {
	case err := <-memberDone:
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("process group member: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel left a process group member alive")
	}

	job = start(map[string]any{"timeout_ms": 20})
	jobPID = pid(job)
	if final := finishJob(t, m, job, "0"); final.Status != jobs.TimedOut || final.CancelRequested {
		t.Fatalf("timed out job: %+v", final)
	}
	assertReaped(jobPID)

	job = start(map[string]any{})
	jobPID = pid(job)
	m.Close()
	assertReaped(jobPID)
	if final := finishJob(t, m, job, "0"); final.Status != jobs.Cancelled || !final.CancelRequested || store.releases.Load() != 3 {
		t.Fatalf("shutdown snapshot: %+v (releases=%d)", final, store.releases.Load())
	}
	assertPublicError(t, m, "exec.start", `{"instance":"run","command":"blocked"}`, "closed")
}

func TestLocalCloseDuringStart(t *testing.T) {
	entered, resume := make(chan struct{}), make(chan struct{})
	store := &testStore{command: func(_, _ string, _ []string) *exec.Cmd {
		close(entered)
		<-resume
		return helperCommand("blocked")
	}}
	m := newManager(store)
	startDone := make(chan error, 1)
	go func() {
		_, err := m.rpc.Handle(t.Context(), "exec.start", json.RawMessage(`{"instance":"run","command":"blocked"}`))
		startDone <- err
	}()
	<-entered
	closeDone := make(chan struct{})
	go func() {
		m.Close()
		close(closeDone)
	}()
	deadline := time.Now().Add(time.Second)
	for {
		m.mu.Lock()
		closed := m.closed
		m.mu.Unlock()
		if closed {
			break
		}
		if time.Now().After(deadline) {
			close(resume)
			t.Fatal("Close did not mark manager as closed")
		}
		time.Sleep(time.Millisecond)
	}
	close(resume)
	select {
	case <-closeDone:
		if store.releases.Load() != 1 {
			t.Fatalf("Close returned before in-flight start was cleaned up, releases=%d", store.releases.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not stop the in-flight job")
	}
	if err := <-startDone; err != errClosed {
		t.Fatalf("start during close: %v", err)
	}
}

func TestLocalListScopeAndPagination(t *testing.T) {
	m := newManager(&testStore{})
	defer m.Close()
	peer := newManager(&testStore{})
	defer peer.Close()
	var ids []string
	for _, name := range []string{"run", "other", "run"} {
		s := call[jobs.Snapshot](t, m, "exec.start", map[string]any{"instance": name, "command": "empty"})
		ids = append(ids, s.JobID)
		finishJob(t, m, s, "0")
	}
	query := map[string]any{"instance": "run", "status": "exited", "limit": 1}
	page := call[listResult](t, m, "exec.list", query)
	if len(page.Jobs) != 1 || page.Jobs[0].JobID != ids[2] || page.NextCursor == "" {
		t.Fatalf("first page: %+v", page)
	}
	query["cursor"] = page.NextCursor
	newJob := call[jobs.Snapshot](t, m, "exec.start", map[string]any{"instance": "run", "command": "empty"})
	finishJob(t, m, newJob, "0")
	last := call[listResult](t, m, "exec.list", query)
	if len(last.Jobs) != 1 || last.Jobs[0].JobID != ids[0] || last.NextCursor != "" {
		t.Fatalf("second page after concurrent submission: %+v", last)
	}
	if all := call[listResult](t, m, "exec.list", map[string]any{}); len(all.Jobs) != 4 {
		t.Fatalf("cross-instance list: %+v", all)
	}
	if empty := call[listResult](t, peer, "exec.list", map[string]any{}); len(empty.Jobs) != 0 || empty.Jobs == nil {
		t.Fatalf("second connection list: %+v", empty)
	}
	assertPublicError(t, m, "exec.list", fmt.Sprintf(`{"cursor":%q}`, page.NextCursor), "list cursor")
	assertPublicError(t, peer, "exec.list", fmt.Sprintf(`{"instance":"run","status":"exited","cursor":%q}`, page.NextCursor), "list cursor")
	assertPublicError(t, m, "exec.poll", fmt.Sprintf(`{"instance":"other","job_id":%q}`, ids[0]), "unavailable")
	assertPublicError(t, peer, "exec.cancel", fmt.Sprintf(`{"instance":"run","job_id":%q}`, ids[0]), "unavailable")
	fresh := call[jobs.Snapshot](t, peer, "exec.start", map[string]any{"instance": "run", "command": "empty"})
	if slices.Contains(ids, fresh.JobID) || fresh.JobID == newJob.JobID {
		t.Fatalf("second connection reused job ID %q", fresh.JobID)
	}
}

func TestLocalValidationAndStartupFailure(t *testing.T) {
	store := &testStore{command: func(_, _ string, _ []string) *exec.Cmd {
		return exec.Command(t.TempDir() + "/private-path/missing")
	}}
	m := newManager(store)
	defer m.Close()
	for _, tc := range []struct{ method, raw, want string }{
		{"exec.start", `[]`, "parameters"},
		{"exec.start", `{"instance":"../run","command":"x"}`, "instance"},
		{"exec.start", `{"instance":"run","command":"  "}`, "command"},
		{"exec.start", `{"instance":"run","command":"x\u0000"}`, "command"},
		{"exec.start", `{"instance":"run","command":"x","workdir":"relative"}`, "workdir"},
		{"exec.start", `{"instance":"run","command":"x","options":{"required":true}}`, "options"},
		{"exec.start", `{"instance":"run","command":"x","options":[]}`, "parameters"},
		{"exec.start", `{"instance":"run","command":"x","executor":"missing"}`, "unknown executor"},
		{"exec.start", `{"instance":"run","command":"x","timeout_ms":0}`, "timeout_ms"},
		{"exec.start", `{"instance":"run","command":"x","timeout_ms":9223372036854775807}`, "timeout_ms"},
		{"exec.poll", `{"wait_ms":-1}`, "wait_ms"},
		{"exec.poll", `{"wait_ms":300001}`, "wait_ms"},
		{"exec.poll", `{"wait_for":"queued"}`, "wait_for"},
		{"exec.poll", `{"cursor":"list:j-x::"}`, "log cursor"},
		{"exec.list", `{"limit":0}`, "limit"},
		{"exec.list", `{"cursor":"0"}`, "list cursor"},
		{"exec.list", `{"status":"unknown"}`, "status"},
	} {
		assertPublicError(t, m, tc.method, tc.raw, tc.want)
	}
	if store.releases.Load() != 0 {
		t.Fatal("invalid request reached process startup")
	}
	_, err := m.rpc.Handle(t.Context(), "exec.start", json.RawMessage(`{"instance":"run","command":"x"}`))
	if err != rpc.PublicError("cannot start local sandbox") || store.releases.Load() != 1 {
		t.Fatalf("startup error = %v, releases = %d", err, store.releases.Load())
	}
	if list := call[listResult](t, m, "exec.list", map[string]any{}); len(list.Jobs) != 0 {
		t.Fatalf("startup failure recorded a job: %+v", list)
	}
}

func TestCompletedLogsExpireWithoutLosingJobOrCursor(t *testing.T) {
	store := &testStore{command: func(_, _ string, argv []string) *exec.Cmd {
		return exec.Command("/bin/sh", "-c", argv[2])
	}}
	m := newManager(store)
	defer m.Close()
	start := func(command string) jobs.Snapshot {
		t.Helper()
		s := call[jobs.Snapshot](t, m, "exec.start", map[string]any{"instance": "run", "command": command})
		m.active.Wait()
		return s
	}

	short := start("printf short")
	full := finishJob(t, m, short, "0")
	if full.Output != "short" || !full.OutputEOF || full.OutputExpired {
		t.Fatalf("initial output = %+v", full)
	}
	large := start("head -c 100000 /dev/zero | tr '\\000' a")
	first := call[jobs.Snapshot](t, m, "exec.poll", pollArgs(large, "0", 0, "completion"))
	if first.OutputEOF || len(first.Output) != logPageSize {
		t.Fatalf("initial large output has %d bytes, EOF = %t", len(first.Output), first.OutputEOF)
	}

	m.mu.Lock()
	m.pruneLogs(time.Now().Add(deliveredLogTTL), completedLogBudget)
	m.mu.Unlock()
	expired := call[jobs.Snapshot](t, m, "exec.poll", pollArgs(short, "0", 0, "completion"))
	if !expired.OutputExpired || !expired.Truncated || !expired.OutputEOF ||
		expired.Output != "" || expired.NextCursor != full.NextCursor ||
		expired.ExitCode == nil || *expired.ExitCode != 0 || expired.Status != jobs.Exited {
		t.Fatalf("expired output = %+v", expired)
	}
	remaining := call[jobs.Snapshot](t, m, "exec.poll", pollArgs(large, first.NextCursor, 0, "completion"))
	if remaining.OutputExpired || !remaining.OutputEOF || len(remaining.Output) != 100000-logPageSize {
		t.Fatalf("after delivering one page, the remaining output has %d bytes, EOF = %t, expired = %t",
			len(remaining.Output), remaining.OutputEOF, remaining.OutputExpired)
	}

	unread := start("printf unread")
	m.mu.Lock()
	m.pruneLogs(time.Now().Add(completedLogTTL), completedLogBudget)
	m.mu.Unlock()
	stale := call[jobs.Snapshot](t, m, "exec.poll", pollArgs(unread, "0", 0, "completion"))
	if !stale.OutputExpired || stale.NextCursor != "6" || stale.Status != jobs.Exited {
		t.Fatalf("unread expired output = %+v", stale)
	}
}

func TestCompletedLogsEvictOldestUnderBudgetPressure(t *testing.T) {
	store := &testStore{command: func(_, _ string, argv []string) *exec.Cmd {
		return exec.Command("/bin/sh", "-c", argv[2])
	}}
	m := newManager(store)
	defer m.Close()
	first := call[jobs.Snapshot](t, m, "exec.start", map[string]any{"instance": "run", "command": "printf first"})
	m.active.Wait()
	last := call[jobs.Snapshot](t, m, "exec.start", map[string]any{"instance": "run", "command": "printf last"})
	m.active.Wait()

	m.mu.Lock()
	lastJob := m.jobs[last.JobID]
	lastJob.mu.Lock()
	budget := cap(lastJob.logs.data)
	lastJob.mu.Unlock()
	m.pruneLogs(time.Now(), budget)
	bytes := m.completedLogBytes
	m.mu.Unlock()

	if bytes != budget {
		t.Fatalf("terminal log memory = %d, want %d", bytes, budget)
	}
	if expired := finishJob(t, m, first, "0"); !expired.OutputExpired || expired.NextCursor != "5" {
		t.Fatalf("oldest job = %+v", expired)
	}
	if retained := finishJob(t, m, last, "0"); retained.OutputExpired || retained.Output != "last" {
		t.Fatalf("newest job = %+v", retained)
	}
}

func TestCompletionRetentionAndDeliveredPriority(t *testing.T) {
	m := &Backend{jobs: make(map[string]*job)}
	now := time.Now()
	add := func(text string, delivered bool) *job {
		j := &job{id: fmt.Sprint(len(m.order)), finishedAt: &now, status: jobs.Exited, outputEOF: true, cmd: exec.Command("true"), release: func() {}}
		j.logs.write([]byte(text))
		if delivered {
			j.finalPageAt = now
		}
		m.jobs[j.id] = j
		m.order = append(m.order, j)
		m.complete(j)
		return j
	}
	unread := add("unread", false)
	read := add("read", true)
	m.pruneLogs(now, cap(unread.logs.data))
	if !read.outputExpired || unread.outputExpired || unread.cmd != nil || unread.release != nil {
		t.Fatal("retention priority or runtime cleanup")
	}
	for range maxCompletedJobs - 1 {
		add("", false)
	}
	if m.completedLogBytes != 0 || len(m.completedLogs) != 0 || len(m.order) != maxCompletedJobs || m.jobs[unread.id] != nil || m.jobs[read.id] != read {
		t.Fatal("incorrect summary or log eviction")
	}
}
