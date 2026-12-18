package slurm

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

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
	errQuery       = rpc.PublicError("Slurm scheduler query failed")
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
