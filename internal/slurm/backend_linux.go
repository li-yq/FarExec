// Package slurm manages FarExec jobs submitted to a Slurm scheduler.
package slurm

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"farexec/internal/instance"
	"farexec/internal/jobs"
	"farexec/internal/rpc"
)

var (
	validSegment      = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9._-]*$")
	errStorage        = rpc.PublicError("cannot access Slurm job storage")
	errJobUnavailable = rpc.PublicError("Slurm job unavailable for this instance and executor")
)

// Backend stores job references and logs on storage shared with compute nodes.
type Backend struct {
	store                             *instance.Store
	cfg                               instance.ExecutorConfig
	name, executable, configPath, uid string

	mu      sync.Mutex
	refresh map[jobKey]*refreshEntry
	pending []record
	worker  bool
}

var _ jobs.Backend = (*Backend)(nil)

// New configures a named Slurm backend. Scheduler commands are resolved on use.
func New(store *instance.Store, name string, cfg instance.ExecutorConfig, configPath string) (*Backend, error) {
	if store == nil || cfg.Type != "slurm" || name == "" || name == "." || name == ".." ||
		strings.ContainsAny(name, "/\x00") || !utf8.ValidString(name) {
		return nil, errors.New("invalid Slurm backend configuration")
	}
	if configPath == "" || strings.ContainsRune(configPath, 0) {
		return nil, errors.New("invalid Slurm configuration path")
	}
	configPath, err := filepath.Abs(configPath)
	if err != nil {
		return nil, errors.New("cannot resolve Slurm configuration path")
	}
	executable, err := os.Executable()
	if err != nil || !filepath.IsAbs(executable) {
		return nil, errors.New("cannot resolve FarExec executable")
	}
	return &Backend{
		store: store, cfg: cfg, name: name, executable: executable, configPath: configPath,
		uid: strconv.Itoa(os.Geteuid()), refresh: make(map[jobKey]*refreshEntry),
	}, nil
}

func (b *Backend) script(p jobs.StartParams) string {
	argv := []string{b.executable, "exec", "--config", b.configPath, p.Instance}
	if p.Workdir != "" {
		argv = append(argv, "--workdir", p.Workdir)
	}
	argv = append(argv, "--", "/bin/bash", "-c", p.Command)
	for i, arg := range argv {
		argv[i] = "'" + strings.ReplaceAll(arg, "'", "'\"'\"'") + "'"
	}
	return "#!/bin/sh\nexec " + strings.Join(argv, " ") + "\n"
}

func (b *Backend) Start(ctx context.Context, p jobs.StartParams) (jobs.Snapshot, error) {
	if p.TimeoutMS != nil {
		return jobs.Snapshot{}, rpc.PublicError("Slurm does not accept timeout_ms; use scheduler walltime")
	}
	if !validSegment.MatchString(p.Instance) || (p.Executor != "" && p.Executor != b.name) {
		return jobs.Snapshot{}, rpc.PublicError("invalid Slurm instance or executor")
	}
	if strings.TrimSpace(p.Command) == "" || strings.ContainsRune(p.Command, 0) {
		return jobs.Snapshot{}, rpc.PublicError("command must be nonempty and cannot contain NUL")
	}
	if p.Workdir != "" && (!filepath.IsAbs(p.Workdir) || strings.ContainsRune(p.Workdir, 0)) {
		return jobs.Snapshot{}, rpc.PublicError("workdir must be an absolute path without NUL")
	}
	argv, err := b.cfg.SubmissionCommand(p.Options)
	if err != nil {
		return jobs.Snapshot{}, rpc.PublicError(err.Error())
	}
	if err := ctx.Err(); err != nil {
		return jobs.Snapshot{}, err
	}

	now := time.Now()
	id := now.Format("060102") + "-" + strings.ToLower(rand.Text())
	r := record{
		Instance: p.Instance, Executor: b.name, ID: id, Comment: "farexec-" + id,
		SubmittedAt: now, SubmissionClusters: submissionClusters(argv),
	}
	dir, err := b.prepare(r, b.script(p))
	if err != nil {
		return jobs.Snapshot{}, err
	}
	// Slurm expands percent escapes in output filenames.
	log := strings.ReplaceAll(filepath.Join(dir, logName), "%", "%%")
	argv = append(argv, "--parsable", "--comment="+r.Comment, "--output="+log,
		"--error="+log, "--open-mode=append", filepath.Join(dir, scriptName))
	if strings.ContainsRune(argv[0], '/') && !filepath.IsAbs(argv[0]) {
		resolved, err := filepath.Abs(argv[0])
		if err == nil {
			argv[0] = resolved
		}
	}
	out, diagnostic, started, submitErr := runCommand(ctx, submitTimeout, argv, submissionEnv(dir), dir, 32<<10)
	nativeID, cluster, receipt := parseReceipt(out)
	// Finish persisting a receipt even if the RPC has already disconnected.
	saveCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), queryTimeout)
	defer stop()
	var reason string
	switch {
	case receipt && (submitErr == nil || strings.HasSuffix(out, "\n")):
		saved, err := b.update(saveCtx, r.key(), func(current *record) error {
			if current.NativeID != "" && (current.NativeID != nativeID ||
				(cluster != "" && current.Cluster != "" && current.Cluster != cluster)) {
				return errIdentity
			}
			current.NativeID = nativeID
			if cluster != "" {
				current.Cluster = cluster
			}
			if current.Status == "" {
				current.Status = jobs.Queued
			}
			return nil
		})
		if err == nil {
			return saved.snapshot(""), nil
		}
		reason = "Slurm sbatch receipt could not be saved"
	case !started || (submitErr != nil && definiteRejection(submitErr, diagnostic)):
		_, err := b.update(saveCtx, r.key(), func(current *record) error {
			if current.NativeID != "" {
				return errIdentity
			}
			current.Rejected = true
			return nil
		})
		if !started {
			return jobs.Snapshot{}, schedulerFailure("sbatch", false, submitErr)
		}
		if err == nil {
			return jobs.Snapshot{}, rpc.PublicError("Slurm submission rejected")
		}
		reason = "Slurm submission rejection could not be saved"
	default:
		if submitErr != nil {
			reason = string(schedulerFailure("sbatch", started, submitErr))
		} else {
			reason = "Slurm sbatch did not return a usable receipt"
		}
	}
	return jobs.Snapshot{}, rpc.PublicError(reason + ". Slurm submission is unconfirmed for job " + id + ". Check the job list for recovery")
}

func definiteRejection(err error, diagnostic string) bool {
	var exit *exec.ExitError
	return errors.As(err, &exit) && exit.Exited() && explicitRejection(diagnostic)
}

func (r record) snapshot(pollError string) jobs.Snapshot {
	return jobs.Snapshot{
		Instance: r.Instance, Executor: r.Executor, JobID: r.ID,
		Status: r.Status, ExitCode: r.ExitCode, CancelRequested: r.CancelRequested,
		SubmittedAt: r.SubmittedAt, StartedAt: r.StartedAt, FinishedAt: r.FinishedAt,
		NextCursor: "0", PollError: pollError,
	}
}

func (b *Backend) key(p jobs.JobParams) (jobKey, error) {
	if p.Executor != "" && p.Executor != b.name {
		return jobKey{}, errJobUnavailable
	}
	return jobKey{instance: p.Instance, id: p.JobID}, nil
}

func (b *Backend) Poll(ctx context.Context, p jobs.PollParams) (jobs.Snapshot, error) {
	if p.WaitMS < 0 || p.WaitMS > 300_000 || (p.WaitFor != "" && p.WaitFor != "output" && p.WaitFor != "completion") {
		return jobs.Snapshot{}, rpc.PublicError("invalid Slurm polling wait")
	}
	offset, err := parseOffset(p.Cursor)
	if err != nil {
		return jobs.Snapshot{}, err
	}
	key, err := b.key(p.JobParams)
	if err != nil {
		return jobs.Snapshot{}, err
	}
	wait := ctx
	if p.WaitMS > 0 {
		var stop context.CancelFunc
		wait, stop = context.WithTimeout(ctx, time.Duration(p.WaitMS)*time.Millisecond)
		defer stop()
	}
	for {
		r, err := b.lookup(key)
		if err != nil {
			return jobs.Snapshot{}, err
		}
		done, pollError := b.requestRefresh(r)
		if p.WaitMS == 0 || jobs.Terminal(r.Status) || wait.Err() != nil {
			return b.pollSnapshot(r, offset, pollError)
		}
		if r.Status != "" && p.WaitFor != "completion" {
			snapshot, err := b.pollSnapshot(r, offset, pollError)
			if err != nil || snapshot.Output != "" || (done == nil && snapshot.PollError != "") {
				return snapshot, err
			}
		}
		if done == nil && (r.Status == "" || pollError != "") {
			return b.pollSnapshot(r, offset, pollError)
		}
		timer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-done:
		case <-wait.Done():
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (b *Backend) pollSnapshot(r record, offset int64, pollError string) (jobs.Snapshot, error) {
	if r.Status == "" {
		if pollError != "" {
			return jobs.Snapshot{}, rpc.PublicError(pollError)
		}
		return jobs.Snapshot{}, errUnconfirmed
	}
	snapshot := r.snapshot(pollError)
	b.readLog(r.key(), offset, &snapshot)
	return snapshot, nil
}

func (b *Backend) Cancel(ctx context.Context, p jobs.JobParams) (jobs.Snapshot, error) {
	key, err := b.key(p)
	if err != nil {
		return jobs.Snapshot{}, err
	}
	r, err := b.lookup(key)
	if err != nil {
		return jobs.Snapshot{}, err
	}
	if jobs.Terminal(r.Status) {
		return b.pollSnapshot(r, 0, "")
	}
	if r.NativeID == "" {
		if done, _ := b.requestRefresh(r); done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return jobs.Snapshot{}, ctx.Err()
			}
		}
	}
	r, err = b.update(ctx, key, func(current *record) error {
		if current.Rejected || current.NativeID == "" {
			return errIdentity
		}
		if jobs.Terminal(current.Status) || current.CancelRequested {
			return nil
		}
		observedAt := time.Now()
		rows, err := b.queue(ctx, current.Cluster)
		if err != nil {
			return err
		}
		row, found, ambiguous := latestMatch(*current, rows)
		if ambiguous || !found ||
			(current.SlurmSubmittedAt != nil && row.submitted != nil && row.submitted.Before(*current.SlurmSubmittedAt)) {
			return errIdentity
		}
		status := activeStatus(row.state)
		if status == "" {
			return errUnconfirmed
		}
		if err := b.cancelNative(ctx, *current); err != nil {
			return err
		}
		current.CancelRequested = true
		current.Status = status
		current.ObservedAt = observedAt
		if row.submitted != nil {
			current.SlurmSubmittedAt = row.submitted
		}
		if status == jobs.Running && row.started != nil {
			current.StartedAt = row.started
		}
		return nil
	})
	if err == errIdentity || err == errUnconfirmed {
		// A job can leave the controller before a cancellation reaches it.
		// Report an already-confirmed terminal result if accounting has it.
		if done, _ := b.requestRefresh(r); done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return jobs.Snapshot{}, ctx.Err()
			}
		}
		if current, lookupErr := b.lookup(key); lookupErr == nil && jobs.Terminal(current.Status) {
			return b.pollSnapshot(current, 0, "")
		}
	}
	if err != nil {
		return jobs.Snapshot{}, err
	}
	return b.pollSnapshot(r, 0, "")
}

func (b *Backend) List(ctx context.Context, instance string) ([]jobs.Snapshot, error) {
	records, err := b.records(instance)
	if err != nil {
		return nil, storageError(err)
	}
	waits := make(map[<-chan struct{}]struct{})
	for _, r := range records {
		if done, _ := b.requestRefresh(r); done != nil {
			waits[done] = struct{}{}
		}
	}
	for done := range waits {
		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	snapshots := make([]jobs.Snapshot, 0, len(records))
	for _, r := range records {
		current, err := b.load(r.key())
		if err != nil {
			return nil, err
		}
		if current.Rejected {
			continue
		}
		_, pollError := b.refreshState(current)
		if current.Status == "" && pollError == "" {
			pollError = errUnconfirmed.Error()
		}
		snapshots = append(snapshots, current.snapshot(pollError))
	}
	return snapshots, nil
}

func pause(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
