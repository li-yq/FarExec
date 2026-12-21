package slurm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"farexec/internal/instance"
	"farexec/internal/jobs"
)

type schedulerFixture struct {
	dir, config string
	root        string
}

func newFixture(t *testing.T) schedulerFixture {
	t.Helper()
	dir := t.TempDir()
	f := schedulerFixture{dir: dir, config: filepath.Join(dir, "executor 'config.toml"), root: filepath.Join(dir, "instances %'")}
	config := fmt.Sprintf("[instances]\nmetadata_storage = %q\n[isolation]\ntype = 'bwrap'\n[execution]\ndefault = 'cpu-batch'\n"+
		"[executors.cpu-batch]\ntype = 'slurm'\nsbatch_command = ['sbatch', '--cpus-per-task={cpus}']\n"+
		"[executors.cpu-batch.resources]\ncpus = { default = 1, min = 1, max = 8 }\n", f.root)
	f.write(t, filepath.Base(f.config), config)
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	t.Setenv("FAREXEC_SLURM_FIXTURE", dir)
	t.Setenv("SLURM_CLUSTERS", "")
	t.Setenv("SBATCH_CLUSTERS", "")
	for _, name := range []string{"sbatch", "squeue", "sacct", "scancel"} {
		preflight := ""
		if name == "sbatch" {
			preflight = `
test -s job.json && test -s run.sh && test -f output.log || exit 90
test "$PWD" = "$(pwd)" && test -z "${SBATCH_ERROR+x}" || exit 91
printf '%s\n' "${SBATCH_ACCOUNT:-}" > "$FAREXEC_SLURM_FIXTURE/account"
`
		}
		script := fmt.Sprintf(`#!/bin/sh
printf 'called\n' >> "$FAREXEC_SLURM_FIXTURE/%[1]s.calls"
printf '%%s\n' "$@" > "$FAREXEC_SLURM_FIXTURE/%[1]s.args"
%[2]s
if test -f "$FAREXEC_SLURM_FIXTURE/%[1]s.fail"; then
  cat "$FAREXEC_SLURM_FIXTURE/%[1]s.fail" >&2
  exit 1
fi
cat "$FAREXEC_SLURM_FIXTURE/%[1]s.out"
`, name, preflight)
		if err := os.WriteFile(filepath.Join(dir, name), []byte(script), 0700); err != nil {
			t.Fatal(err)
		}
		f.write(t, name+".out", "")
	}
	store, _, err := instance.OpenWithExecution(f.config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Handle("instance.create", json.RawMessage(`{"name":"run"}`)); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f schedulerFixture) backend(t *testing.T) *Backend {
	t.Helper()
	store, cfg, err := instance.OpenWithExecution(f.config)
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(store, cfg.Default, cfg.Executors[cfg.Default], f.config)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (f schedulerFixture) write(t *testing.T, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(f.dir, name), []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
}

func (f schedulerFixture) read(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(f.dir, name))
	if name != "" && strings.HasSuffix(name, ".calls") && errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func startJob(t *testing.T, b *Backend) jobs.JobParams {
	t.Helper()
	receipt, err := b.Start(t.Context(), jobs.StartParams{Instance: "run", Command: "printf 'safe'"})
	if err != nil || receipt.Status != jobs.Queued {
		t.Fatalf("start = %+v, %v", receipt, err)
	}
	return jobs.JobParams{Instance: "run", Executor: b.name, JobID: receipt.JobID}
}

func (f schedulerFixture) jobPath(j jobs.JobParams, name string) string {
	return filepath.Join(f.root, j.Instance, "jobs", j.Executor, activeBucket, j.JobID, name)
}

func markDue(b *Backend, j jobs.JobParams) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if entry := b.refresh[jobKey{instance: j.Instance, id: j.JobID}]; entry != nil {
		entry.next = time.Time{}
	}
}

func (f schedulerFixture) queueRows(t *testing.T, id, state, jobID string, submitted time.Time) {
	t.Helper()
	when := submitted.Local().Format(timeLayout)
	f.write(t, "squeue.out", fmt.Sprintf("%s|%s|farexec-%s|%s|%s\n", id, state, jobID, when, when))
}

func (f schedulerFixture) accountingRows(t *testing.T, id, state, exit, jobID string, submitted time.Time) {
	t.Helper()
	when := submitted.Local().Format(timeLayout)
	f.write(t, "sacct.out", fmt.Sprintf("%s|%s|%s|farexec-%s|alpha|%s|%s|%s\n", id, state, exit, jobID, when, when, when))
}

func TestSubmissionAndLogResume(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	b.executable = filepath.Join(f.dir, "probe 'binary")
	if err := os.WriteFile(b.executable, []byte("#!/bin/sh\nprintf '%s\\000' \"$@\"\nexit 17\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SBATCH_ACCOUNT", "preserve-account")
	t.Setenv("SBATCH_ERROR", "/must-not-be-used")
	f.write(t, "sbatch.out", "718;alpha\n")
	workdir, command := "/work dir/'$foo", "printf '%s' \"$(whoami)\"\n# embedded comment"
	submitted, err := b.Start(t.Context(), jobs.StartParams{
		Instance: "run", Executor: b.name, Workdir: workdir, Command: command,
		Options: map[string]json.RawMessage{"cpus": json.RawMessage("4")},
	})
	if err != nil || submitted.Status != jobs.Queued || submitted.NextCursor != "0" {
		t.Fatalf("start = %+v, %v", submitted, err)
	}
	job := jobs.JobParams{Instance: "run", Executor: b.name, JobID: submitted.JobID}
	if len(job.JobID) != len("YYYYMMDD-abcdefgh") {
		t.Fatalf("unexpected Slurm ID %s", job.JobID)
	}
	log := f.jobPath(job, logName)
	args := f.read(t, "sbatch.args")
	for _, want := range []string{"--cpus-per-task=4", "--parsable", "--open-mode=append",
		"--comment=farexec-" + job.JobID, "--output=" + strings.ReplaceAll(log, "%", "%%"),
		"--error=" + strings.ReplaceAll(log, "%", "%%"), f.jobPath(job, scriptName)} {
		if !strings.Contains(args, want+"\n") {
			t.Fatalf("missing argument %q in %q", want, args)
		}
	}
	if account := strings.TrimSpace(f.read(t, "account")); account != "preserve-account" {
		t.Fatalf("SBATCH_ACCOUNT lost: %q", account)
	}
	probe := exec.Command("/bin/sh", f.jobPath(job, scriptName))
	argv, err := probe.Output()
	var exit *exec.ExitError
	want := strings.Join([]string{"exec", "--config", f.config, "run", "--workdir", workdir, "--", "/bin/bash", "-c", command, ""}, "\x00")
	if !errors.As(err, &exit) || exit.ExitCode() != 17 || string(argv) != want {
		t.Fatalf("script argv or exit: %q, %v", argv, err)
	}

	content := strings.Repeat("x", logPageSize-1) + "界\n"
	if err := os.WriteFile(log, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	f.accountingRows(t, "718", "FAILED", "17:0", job.JobID, submitted.SubmittedAt)
	reconnected := f.backend(t)
	if _, err := reconnected.List(t.Context(), jobs.ListQuery{Instance: "run"}); err != nil {
		t.Fatal(err)
	}
	first, err := reconnected.Poll(t.Context(), jobs.PollParams{JobParams: job, WaitMS: 1000, WaitFor: "completion"})
	if err != nil || first.Status != jobs.Exited || first.ExitCode == nil || *first.ExitCode != 17 ||
		len(first.Output) != logPageSize-1 || !first.Truncated || first.OutputEOF {
		t.Fatalf("first log page: status %s, exit %v, bytes %d, cursor %q, truncated %t, EOF %t, err %v",
			first.Status, first.ExitCode, len(first.Output), first.NextCursor, first.Truncated, first.OutputEOF, err)
	}
	last, err := reconnected.Poll(t.Context(), jobs.PollParams{JobParams: job, Cursor: first.NextCursor})
	if err != nil || last.Output != "界\n" || !last.OutputEOF || last.Truncated {
		t.Fatalf("last log page = %+v, %v", last, err)
	}
	if f.read(t, "squeue.calls") != "called\n" || f.read(t, "sacct.calls") != "called\n" {
		t.Fatal("terminal log reads queried the scheduler again")
	}
	finishedLog := filepath.Join(f.root, job.Instance, "jobs", job.Executor, doneBucket, job.JobID, logName)
	if _, err := os.Stat(log); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("terminal job still in active: %v", err)
	}
	if err := os.Truncate(finishedLog, 0); err != nil {
		t.Fatal(err)
	}
	shrunk, err := reconnected.Poll(t.Context(), jobs.PollParams{JobParams: job, Cursor: last.NextCursor})
	if err != nil || shrunk.OutputEOF || shrunk.NextCursor != last.NextCursor || shrunk.PollError == "" {
		t.Fatalf("truncated file reset the cursor: %+v, %v", shrunk, err)
	}
}

func TestLostReceiptRecoveryBatchesAndVerifiesCancellation(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	f.write(t, "sbatch.out", "lost receipt\n")
	for range 2 {
		if _, err := b.Start(t.Context(), jobs.StartParams{Instance: "run", Command: "true"}); err == nil {
			t.Fatal("submission without a receipt succeeded")
		}
	}
	intents, err := b.List(t.Context(), jobs.ListQuery{Instance: "run"})
	if err != nil || len(intents) != 2 || intents[0].Status != "" || intents[0].PollError == "" {
		t.Fatalf("unconfirmed intents = %+v, %v", intents, err)
	}
	if f.read(t, "squeue.calls") != "called\n" || f.read(t, "sacct.calls") != "called\n" {
		t.Fatal("the two unresolved jobs should use one queue and one accounting call")
	}
	r := intents[0]
	job := jobs.JobParams{Instance: r.Instance, Executor: r.Executor, JobID: r.JobID}
	markDue(b, job)
	f.queueRows(t, "817", "PENDING", job.JobID, r.SubmittedAt)
	f.write(t, "sacct.fail", "accounting temporarily unavailable")
	poll, err := b.Poll(t.Context(), jobs.PollParams{JobParams: job, WaitMS: 1000})
	if err != nil || poll.Status != jobs.Queued || poll.OutputEOF || f.read(t, "sacct.calls") != "called\n" {
		t.Fatalf("active queue recovery = %+v, %v", poll, err)
	}
	f.queueRows(t, "817", "RUNNING", "different-job", r.SubmittedAt)
	ack, err := b.Cancel(t.Context(), job)
	if err == nil || ack.CancelRequested || f.read(t, "scancel.calls") != "" {
		t.Fatalf("a reused Slurm ID was accepted for cancellation: %+v, %v", ack, err)
	}
	f.queueRows(t, "817", "PENDING", job.JobID, r.SubmittedAt)
	for range 2 {
		ack, err := b.Cancel(t.Context(), job)
		if err != nil || !ack.CancelRequested || ack.Status != jobs.Queued {
			t.Fatalf("cancel = %+v, %v", ack, err)
		}
	}
	if f.read(t, "scancel.calls") != "called\n" || f.read(t, "sbatch.calls") != "called\ncalled\n" {
		t.Fatal("a submission or cancellation was replayed")
	}
	if args := f.read(t, "scancel.args"); !strings.HasSuffix(args, "817\n") {
		t.Fatalf("scancel args = %q", args)
	}
}

func TestAmbiguousRecoveryAndQueryBackoff(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	t.Setenv("SLURM_CLUSTERS", "alpha,beta")
	if _, err := b.Start(t.Context(), jobs.StartParams{Instance: "run", Command: "true"}); err == nil {
		t.Fatal("submission without a receipt succeeded")
	}
	records, err := b.activeRecords(t.Context(), []string{"run"})
	if err != nil || len(records) != 1 {
		t.Fatalf("intent records = %+v, %v", records, err)
	}
	r := records[0]
	f.queueRows(t, "919", "RUNNING", r.ID, r.SubmittedAt)
	job := jobs.JobParams{Instance: r.Instance, Executor: r.Executor, JobID: r.ID}
	for range 2 {
		if _, err := b.Poll(t.Context(), jobs.PollParams{JobParams: job, WaitMS: 1000}); err != errIdentity {
			t.Fatalf("ambiguous cluster match: %v", err)
		}
	}
	if f.read(t, "squeue.calls") != "called\ncalled\n" || f.read(t, "sacct.calls") != "called\ncalled\n" {
		t.Fatal("ambiguous recovery did not check both clusters once")
	}
	if cached, err := b.lookup(r.key()); err != nil || cached.NativeID != "" {
		t.Fatalf("ambiguous identity persisted: %+v, %v", cached, err)
	}
	markDue(b, job)
	f.write(t, "squeue.fail", "controller connection timed out")
	if _, err := b.Poll(t.Context(), jobs.PollParams{JobParams: job, WaitMS: 1000}); err == nil || err.Error() != "Slurm squeue failed" {
		t.Fatalf("controller failure = %v", err)
	}
	b.mu.Lock()
	next := b.refresh[r.key()].next
	b.mu.Unlock()
	if time.Until(next) <= 5*time.Second {
		t.Fatalf("refresh failed to back off: %v", time.Until(next))
	}
}

func pollAfterRefresh(t *testing.T, b *Backend, job jobs.JobParams) (jobs.Snapshot, error) {
	t.Helper()
	r, err := b.lookup(jobKey{instance: job.Instance, id: job.JobID})
	if err != nil {
		t.Fatal(err)
	}
	if done, _ := b.requestRefresh(r); done != nil {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("scheduler refresh did not finish")
		}
	}
	return b.Poll(t.Context(), jobs.PollParams{JobParams: job})
}

func TestZeroWaitPollUsesCachedStateWhileRefreshing(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	f.write(t, "sbatch.out", "718;alpha\n")
	job := startJob(t, b)
	r, err := b.lookup(jobKey{instance: job.Instance, id: job.JobID})
	if err != nil {
		t.Fatal(err)
	}
	f.queueRows(t, "718", "RUNNING", job.JobID, r.SubmittedAt)
	f.write(t, "squeue", `#!/bin/sh
while [ ! -f "$FAREXEC_SLURM_FIXTURE/release" ]; do sleep 0.01; done
cat "$FAREXEC_SLURM_FIXTURE/squeue.out"
`)
	defer f.write(t, "release", "")
	if err := os.WriteFile(f.jobPath(job, logName), []byte("started"), 0600); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	got, err := b.Poll(ctx, jobs.PollParams{JobParams: job, WaitFor: "completion"})
	if err != nil || got.Status != jobs.Queued || got.Output != "started" {
		t.Fatalf("zero-wait poll = %+v, %v", got, err)
	}
	done, _ := b.refreshState(r)
	if done == nil {
		t.Fatal("poll did not start a background refresh")
	}
	f.write(t, "release", "")
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduler refresh did not finish")
	}
	got, err = b.Poll(t.Context(), jobs.PollParams{JobParams: job, Cursor: got.NextCursor})
	if err != nil || got.Status != jobs.Running || got.Output != "" {
		t.Fatalf("poll after refresh = %+v, %v", got, err)
	}
}

func TestPreemptionIsTerminal(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	f.write(t, "sbatch.out", "42;alpha\n")
	job := startJob(t, b)
	r, err := b.lookup(jobKey{instance: job.Instance, id: job.JobID})
	if err != nil {
		t.Fatal(err)
	}
	f.queueRows(t, "42", "PREEMPTED", job.JobID, r.SubmittedAt)
	f.accountingRows(t, "42", "PREEMPTED", "0:15", job.JobID, r.SubmittedAt)
	p, err := pollAfterRefresh(t, b, job)
	if err != nil || p.Status != jobs.Failed || p.PollError != "" || !p.OutputEOF || p.ExitCode != nil {
		t.Fatalf("accounted preemption = %+v, %v", p, err)
	}
}

func TestAmbiguousAllocation(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	f.write(t, "sbatch.out", "42;alpha\n")
	job := startJob(t, b)
	now := time.Now()
	f.accountingRows(t, "42", "COMPLETED", "0:0", job.JobID, now)
	first := f.read(t, "sacct.out")
	f.accountingRows(t, "42", "FAILED", "1:0", job.JobID, now.Add(time.Second))
	f.write(t, "sacct.out", first+f.read(t, "sacct.out"))
	p, err := pollAfterRefresh(t, b, job)
	if err != nil || p.Status != jobs.Queued || p.PollError != errIdentity.Error() {
		t.Fatalf("ambiguous accounting = %+v, %v", p, err)
	}
	f.queueRows(t, "42", "RUNNING", job.JobID, now)
	first = f.read(t, "squeue.out")
	f.queueRows(t, "42", "RUNNING", job.JobID, now.Add(time.Second))
	f.write(t, "squeue.out", first+f.read(t, "squeue.out"))
	if _, err := b.Cancel(t.Context(), job); err != errIdentity || f.read(t, "scancel.calls") != "" {
		t.Fatalf("ambiguous cancellation = %v", err)
	}
}

func TestSymlinkedLog(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	f.write(t, "sbatch.out", "42;alpha\n")
	job := startJob(t, b)
	f.queueRows(t, "42", "RUNNING", job.JobID, time.Now())
	f.write(t, "outside", "sensitive data")
	log := f.jobPath(job, logName)
	if err := os.Remove(log); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(f.dir, "outside"), log); err != nil {
		t.Fatal(err)
	}
	p, err := pollAfterRefresh(t, b, job)
	if err != nil || p.Output != "" || p.OutputEOF || !strings.Contains(p.PollError, "cannot read Slurm job output") {
		t.Fatalf("symlinked log was accepted: %+v, %v", p, err)
	}
}

func TestExplicitRejectionStaysOutOfList(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	f.write(t, "sbatch.fail", "sbatch: error: Batch job submission failed: Invalid account")
	if _, err := b.Start(t.Context(), jobs.StartParams{Instance: "run", Command: "true"}); err == nil ||
		err.Error() != "Slurm submission rejected" {
		t.Fatalf("explicit rejection: %v", err)
	}
	list, err := b.List(t.Context(), jobs.ListQuery{Instance: "run"})
	if err != nil || len(list) != 0 || f.read(t, "squeue.calls") != "" {
		t.Fatalf("list included a rejected submission: %+v, %v", list, err)
	}
}

func TestListUsesActiveBucketAndReadsHistoryByDay(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	makeRecord := func(when time.Time, suffix string, terminal bool) record {
		t.Helper()
		id := jobDay(when) + "-" + suffix
		r := record{Instance: "run", Executor: b.name, ID: id, Comment: "farexec-" + id, SubmittedAt: when}
		if _, err := b.prepare(r, "#!/bin/sh\nexit 0\n"); err != nil {
			t.Fatal(err)
		}
		if terminal {
			if _, err := b.update(t.Context(), r.key(), func(current *record) error {
				current.Status = jobs.Exited
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		return r
	}

	base := time.Date(2026, time.December, 19, 12, 0, 0, 0, time.UTC)
	newest := makeRecord(base, "a", true)
	sameDay := makeRecord(base.Add(-time.Hour), "z", true)
	older := makeRecord(base.AddDate(0, 0, -1), "a", true)
	active := makeRecord(base.AddDate(0, 0, -2), "a", false)
	for _, existing := range []record{newest, active} {
		if _, err := b.prepare(existing, "exit 1"); err != errIDCollision {
			t.Fatalf("reused job ID %s: %v", existing.ID, err)
		}
	}
	corrupt := makeRecord(base.AddDate(0, 0, -3), "a", true)
	path := filepath.Join(f.root, "run", "jobs", b.name, doneBucket, corrupt.ID, recordName)
	if err := os.WriteFile(path, []byte("invalid record"), 0600); err != nil {
		t.Fatal(err)
	}

	got, err := b.List(t.Context(), jobs.ListQuery{Status: "active"})
	if err != nil || len(got) != 1 || got[0].JobID != active.ID ||
		got[0].Status != "" || got[0].PollError == "" {
		t.Fatalf("active list = %+v, %v", got, err)
	}
	var after *jobs.Snapshot
	for _, want := range []record{newest, sameDay, older} {
		got, err = b.List(t.Context(), jobs.ListQuery{Status: jobs.Exited, Limit: 1, After: after})
		if err != nil || len(got) != 1 || got[0].JobID != want.ID {
			t.Fatalf("history page for %s = %+v, %v", want.ID, got, err)
		}
		after = &got[0]
	}
}

func TestRefreshAfterPeerRecovery(t *testing.T) {
	f := newFixture(t)
	a, b := f.backend(t), f.backend(t)
	f.write(t, "sbatch.out", "817;alpha\n")
	j := startJob(t, a)
	f.write(t, "squeue.fail", "down")
	q := jobs.ListQuery{Instance: "run"}
	if got, err := a.List(t.Context(), q); err != nil || len(got) != 1 || got[0].PollError == "" {
		t.Fatalf("failure: %+v %v", got, err)
	}
	if err := os.Remove(filepath.Join(f.dir, "squeue.fail")); err != nil {
		t.Fatal(err)
	}
	f.queueRows(t, "817", "RUNNING", j.JobID, time.Now())
	for _, backend := range []*Backend{b, a} {
		got, err := backend.List(t.Context(), q)
		if err != nil || len(got) != 1 || got[0].Status != jobs.Running || got[0].PollError != "" {
			t.Fatalf("recovery: %+v %v", got, err)
		}
	}
}

func TestConcurrentRecordReplacement(t *testing.T) {
	if os.Getenv("FAREXEC_TEST_RECORD_WRITER") == "1" {
		dir := os.NewFile(3, "job")
		defer dir.Close()
		var r record
		if err := json.NewDecoder(os.Stdin).Decode(&r); err != nil {
			t.Fatal(err)
		}
		for range 300 {
			r.ObservedAt = time.Now()
			if err := saveRecord(dir, r); err != nil {
				t.Fatal(err)
			}
		}
		return
	}
	f := newFixture(t)
	b := f.backend(t)
	f.write(t, "sbatch.out", "123;alpha\n")
	j := startJob(t, b)
	key, _ := b.key(j)
	dir, err := b.jobDir(key)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	r, err := b.load(key)
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestConcurrentRecordReplacement$")
	cmd.Env = append(os.Environ(), "FAREXEC_TEST_RECORD_WRITER=1")
	cmd.ExtraFiles = []*os.File{dir}
	cmd.Stdin = strings.NewReader(string(data))
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
	}()
	for range 1500 {
		if _, err := b.lookup(key); err != nil {
			t.Fatal(err)
		}
	}
}
