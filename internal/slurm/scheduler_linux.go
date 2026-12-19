package slurm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"farexec/internal/jobs"
	"farexec/internal/rpc"
)

const (
	queryTimeout  = 5 * time.Second
	submitTimeout = 30 * time.Second
	timeLayout    = "2006-01-02T15:04:05"
	submitSlack   = 5 * time.Minute
)

var (
	validNativeID  = regexp.MustCompile("^[1-9][0-9]{0,19}$")
	validCluster   = regexp.MustCompile("^[A-Za-z0-9][A-Za-z0-9_.-]*$")
	errUnconfirmed = rpc.PublicError("Slurm job state is unconfirmed")
	errIdentity    = rpc.PublicError("Slurm job identity is unconfirmed")
)

type schedulerRow struct {
	id, cluster, state, comment, exit string
	submitted, started, finished      *time.Time
}

type boundedBuffer struct {
	buf      bytes.Buffer
	limit    int
	exceeded bool
}

func (b *boundedBuffer) Write(p []byte) (int, error) {
	n := min(len(p), b.limit-b.buf.Len())
	_, _ = b.buf.Write(p[:n])
	b.exceeded = b.exceeded || n < len(p)
	return len(p), nil
}

// runCommand reports whether the executable was started, independently of its
// output and exit status. Scheduler diagnostics can contain host details.
func runCommand(ctx context.Context, timeout time.Duration, argv, env []string, dir string, outputLimit int) (out, diagnostic string, started bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env, cmd.Dir = env, dir
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if err == syscall.ESRCH {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = 250 * time.Millisecond
	stdout, stderr := boundedBuffer{limit: outputLimit}, boundedBuffer{limit: 32 << 10}
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Start(); err != nil {
		return "", "", false, err
	}
	err = cmd.Wait()
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if stdout.exceeded {
		return "", "", true, errors.New("scheduler output exceeded limit")
	}
	return stdout.buf.String(), stderr.buf.String(), true, err
}

func submissionEnv(dir string) []string {
	var env []string
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		switch key {
		case "SBATCH_PARSABLE", "SBATCH_COMMENT", "SBATCH_OUTPUT", "SBATCH_ERROR",
			"SBATCH_OPEN_MODE", "SBATCH_WRAP", "SBATCH_WAIT", "PWD":
			continue
		}
		env = append(env, entry)
	}
	return append(env, "PWD="+dir)
}

func queryEnv() []string {
	var env []string
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "SQUEUE_") || strings.HasPrefix(key, "SACCT_") ||
			strings.HasPrefix(key, "SCANCEL_") || key == "SLURM_CLUSTERS" ||
			key == "SLURM_TIME_FORMAT" || key == "LC_ALL" {
			continue
		}
		env = append(env, entry)
	}
	return append(env, "SLURM_TIME_FORMAT=standard", "LC_ALL=C")
}

func submissionClusters(argv []string) []string {
	clusters := os.Getenv("SLURM_CLUSTERS")
	if clusters == "" {
		clusters = os.Getenv("SBATCH_CLUSTERS")
	}
	for i := 1; i < len(argv); i++ {
		arg := argv[i]
		switch {
		case arg == "--clusters" || arg == "-M":
			if i+1 < len(argv) {
				i++
				clusters = argv[i]
			}
		case strings.HasPrefix(arg, "--clusters="):
			clusters = strings.TrimPrefix(arg, "--clusters=")
		case strings.HasPrefix(arg, "-M"):
			clusters = strings.TrimPrefix(strings.TrimPrefix(arg, "-M"), "=")
		}
	}
	var result []string
	for cluster := range strings.SplitSeq(clusters, ",") {
		if validCluster.MatchString(cluster) {
			result = append(result, cluster)
		}
	}
	slices.Sort(result)
	return slices.Compact(result)
}

func parseReceipt(out string) (id, cluster string, ok bool) {
	id, cluster, separated := strings.Cut(strings.TrimSpace(out), ";")
	return id, cluster, validNativeID.MatchString(id) && (!separated || validNamedCluster(cluster))
}

func validNamedCluster(cluster string) bool {
	return validCluster.MatchString(cluster) && !strings.EqualFold(cluster, "all")
}

func explicitRejection(diagnostic string) bool {
	diagnostic = strings.ToLower(diagnostic)
	for _, reason := range []string{
		"invalid account", "invalid partition", "invalid qos", "invalid time limit",
		"invalid node", "invalid generic resource", "invalid feature", "invalid option",
		"unrecognized option", "requested node configuration is not available",
		"job violates accounting/qos policy", "access/permission denied",
		"unable to open file", "this does not look like a batch script",
	} {
		if strings.Contains(diagnostic, reason) {
			return true
		}
	}
	return false
}

func parseSlurmTime(s string) *time.Time {
	t, err := time.ParseInLocation(timeLayout, s, time.Local)
	if err != nil {
		return nil
	}
	return &t
}

func readRows(data, cluster string, accounting, strict bool) ([]schedulerRow, error) {
	if strings.EqualFold(cluster, "all") {
		cluster = ""
	}
	var rows []schedulerRow
	for line := range strings.SplitSeq(data, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if heading, ok := strings.CutPrefix(strings.ToLower(line), "cluster:"); ok {
			if name := strings.TrimSpace(heading); validNamedCluster(name) {
				cluster = strings.TrimSpace(line[len("cluster:"):])
			} else if strict {
				return nil, errUnconfirmed
			}
			continue
		}
		f := strings.Split(line, "|")
		fields := 5
		if accounting {
			fields = 8
		}
		if strict && (len(f) != fields || strings.TrimSpace(f[1]) == "") {
			return nil, errUnconfirmed
		}
		if len(f) != fields || !validNativeID.MatchString(strings.TrimSpace(f[0])) {
			if strict && (!strings.ContainsAny(f[0], "_+.") || strings.Contains(line, "farexec-")) {
				return nil, errUnconfirmed
			}
			// Also skip array/heterogeneous allocations and individual steps.
			continue
		}
		for i := range f {
			f[i] = strings.TrimSpace(f[i])
		}
		row := schedulerRow{id: f[0], state: f[1], cluster: cluster}
		if accounting {
			row.exit, row.comment, row.cluster = f[2], f[3], f[4]
			if !validNamedCluster(row.cluster) {
				if strict {
					return nil, errUnconfirmed
				}
				continue
			}
			row.submitted, row.started, row.finished = parseSlurmTime(f[5]), parseSlurmTime(f[6]), parseSlurmTime(f[7])
		} else {
			row.comment, row.submitted, row.started = f[2], parseSlurmTime(f[3]), parseSlurmTime(f[4])
		}
		rows = append(rows, row)
	}
	return rows, nil
}

func (b *Backend) queue(ctx context.Context, cluster string) ([]schedulerRow, error) {
	argv := []string{"squeue", "-h", "-t", "all", "--user=" + b.uid, "-o", "%i|%T|%k|%V|%S"}
	if cluster != "" {
		argv = append(argv, "--clusters="+cluster)
	} else {
		argv = append(argv, "--local")
	}
	out, _, started, err := runCommand(ctx, queryTimeout, argv, queryEnv(), "", 8<<20)
	if err != nil {
		return nil, schedulerFailure(argv[0], started, err)
	}
	return readRows(out, cluster, false, b.archiveProbe)
}

func (b *Backend) accounting(ctx context.Context, cluster string, from time.Time, ids []string) ([]schedulerRow, error) {
	argv := []string{"sacct", "-X", "-n", "-P", "--duplicates", "--user=" + b.uid,
		"-o", "JobIDRaw,State%40,ExitCode,Comment%128,Cluster%64,Submit,Start,End",
		"--starttime=" + from.Add(-submitSlack).Local().Format(timeLayout),
		"--endtime=" + time.Now().Add(submitSlack).Local().Format(timeLayout)}
	if cluster != "" {
		argv = append(argv, "--clusters="+cluster)
	} else {
		argv = append(argv, "--local")
	}
	if len(ids) != 0 {
		argv = append(argv, "--jobs="+strings.Join(ids, ","))
	}
	out, _, started, err := runCommand(ctx, queryTimeout, argv, queryEnv(), "", 8<<20)
	if err != nil {
		return nil, schedulerFailure(argv[0], started, err)
	}
	return readRows(out, cluster, true, b.archiveProbe)
}

func matches(r record, row schedulerRow) bool {
	if row.comment != r.Comment || (r.NativeID != "" && row.id != r.NativeID) ||
		(r.Cluster != "" && row.cluster != r.Cluster) {
		return false
	}
	if row.submitted == nil {
		return r.NativeID != ""
	}
	return !row.submitted.Before(r.SubmittedAt.Add(-submitSlack)) &&
		!row.submitted.After(time.Now().Add(submitSlack))
}

func activeStatus(state string) string {
	switch state {
	case "PENDING", "REQUEUED", "REQUEUE_FED", "REQUEUE_HOLD", "RESV_DEL_HOLD", "SPECIAL_EXIT":
		return jobs.Queued
	case "RUNNING", "CONFIGURING", "COMPLETING", "SUSPENDED", "STOPPED", "SIGNALING", "STAGE_OUT", "RESIZING":
		return jobs.Running
	default:
		return ""
	}
}

func accountingStatus(row schedulerRow) (string, *int) {
	state, _, _ := strings.Cut(row.state, " ")
	codeText, signalText, ok := strings.Cut(row.exit, ":")
	code, codeErr := strconv.Atoi(codeText)
	signal, signalErr := strconv.Atoi(signalText)
	validExit := ok && codeErr == nil && signalErr == nil && code >= 0 && signal >= 0
	var exit *int
	if validExit && signal == 0 {
		exit = &code
	}
	switch state {
	case "REQUEUED", "REQUEUE_FED", "REQUEUE_HOLD":
		return jobs.Queued, nil
	case "COMPLETED":
		return jobs.Exited, exit
	case "CANCELLED":
		return jobs.Cancelled, exit
	case "TIMEOUT", "DEADLINE":
		return jobs.TimedOut, exit
	case "FAILED":
		if validExit && signal == 0 && code != 0 {
			return jobs.Exited, exit
		}
		return jobs.Failed, exit
	case "PREEMPTED":
		if row.finished == nil {
			return "", nil
		}
		return jobs.Failed, exit
	case "BOOT_FAIL", "NODE_FAIL", "OUT_OF_MEMORY", "REVOKED", "LAUNCH_FAILED":
		return jobs.Failed, exit
	default:
		return "", nil
	}
}

func (b *Backend) cancelNative(ctx context.Context, r record) error {
	argv := []string{"scancel", "--ctld", "--user=" + b.uid}
	if r.Cluster != "" {
		argv = append(argv, "--clusters="+r.Cluster)
	}
	argv = append(argv, r.NativeID)
	_, _, started, err := runCommand(ctx, queryTimeout, argv, queryEnv(), "", 32<<10)
	if err != nil {
		return rpc.PublicError(fmt.Sprintf("%s. Slurm cancellation was not confirmed for job %s", schedulerFailure("scancel", started, err), r.ID))
	}
	return nil
}

// Scheduler commands can report host-specific details on stderr. Identify
// the failing stage and the reason while keeping those details server-side.
func schedulerFailure(command string, started bool, err error) rpc.PublicError {
	prefix := "Slurm " + command
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return rpc.PublicError(prefix + " timed out")
	case errors.Is(err, context.Canceled):
		return rpc.PublicError(prefix + " was canceled")
	case !started:
		return rpc.PublicError(prefix + " could not be started")
	default:
		return rpc.PublicError(prefix + " failed")
	}
}
