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
}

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
		uid: strconv.Itoa(os.Geteuid()),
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
	case !started || (submitErr != nil && definiteRejection(submitErr, diagnostic)):
		_, err := b.update(saveCtx, r.key(), func(current *record) error {
			if current.NativeID != "" {
				return errIdentity
			}
			current.Rejected = true
			return nil
		})
		if err == nil {
			return jobs.Snapshot{}, rpc.PublicError("Slurm submission rejected")
		}
	}
	return jobs.Snapshot{}, rpc.PublicError("Slurm submission is unconfirmed for job " + id + "; check the job list for recovery")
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
