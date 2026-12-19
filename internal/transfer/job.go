package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"farexec/internal/diagnostics"
)

type job struct {
	index int
	mu    sync.Mutex

	snapshot Snapshot
	progress chan struct{}
	done     chan struct{}
	stop     chan struct{}
}

type stream struct {
	source     *os.File
	target     *os.File
	pullStderr *diagnostics.Stderr
	pushStderr *diagnostics.Stderr
}

func (s stream) close() {
	_ = s.source.Close()
	_ = s.target.Close()
}

func launch(pull, push *exec.Cmd) (stream, error) {
	if err := prepareProcess(pull); err != nil {
		return stream{}, err
	}
	if err := prepareProcess(push); err != nil {
		return stream{}, err
	}
	source, pullOut, err := os.Pipe()
	if err != nil {
		return stream{}, errors.New("cannot open transfer source pipe")
	}
	defer pullOut.Close()
	pushIn, target, err := os.Pipe()
	if err != nil {
		_ = source.Close()
		return stream{}, errors.New("cannot open transfer target pipe")
	}
	defer pushIn.Close()
	s := stream{source: source, target: target, pullStderr: &diagnostics.Stderr{}, pushStderr: &diagnostics.Stderr{}}

	pull.Stdin, pull.Stdout, pull.Stderr = nil, pullOut, s.pullStderr
	push.Stdin, push.Stdout, push.Stderr = pushIn, nil, s.pushStderr
	if err := startProcess(pull, "pull"); err != nil {
		s.close()
		return stream{}, err
	}
	if err := startProcess(push, "push"); err != nil {
		_ = stopProcessGroup(pull)
		s.close()
		_ = reap(pull, observeExit(pull))
		return stream{}, err
	}
	return s, nil
}

func startProcess(cmd *exec.Cmd, stage string) error {
	// Disable os/exec's context watcher. Job cancellation owns group signaling.
	// Bound the stderr drain if a descendant inherited the descriptor.
	cmd.Cancel, cmd.WaitDelay = nil, 500*time.Millisecond
	err := cmd.Start()
	closeExtraFiles(cmd)
	if errors.Is(err, syscall.E2BIG) {
		return fmt.Errorf("%s transfer command exceeds argument size limits. Split the file list or use a directory", stage)
	}
	if err != nil {
		slog.Warn("cannot start transfer endpoint", "component", "gateway", "stage", stage, "error", err)
		return fmt.Errorf("cannot start transfer %s endpoint", stage)
	}
	return nil
}

func closeExtraFiles(cmd *exec.Cmd) {
	if cmd != nil {
		for _, f := range cmd.ExtraFiles {
			if f != nil {
				_ = f.Close()
			}
		}
		cmd.ExtraFiles = nil
	}
}

type event struct {
	stage string
	err   error
}

func (j *job) run(pull, push *exec.Cmd, s stream) {
	events := make(chan event, 3)
	go func() { events <- event{"pull", observeExit(pull)} }()
	go func() { events <- event{"push", observeExit(push)} }()
	go func() {
		_, err := io.Copy(countingWriter{j, s.target}, s.source)
		s.close()
		events <- event{"copy", err}
	}()

	endpoints := map[string]*exec.Cmd{"pull": pull, "push": push}
	status, stage, message := succeeded, "", ""
	stop := j.stop
	for pending := 3; pending > 0; {
		select {
		case <-stop:
			status = cancelled
		case e := <-events:
			pending--
			var explanation string
			if cmd := endpoints[e.stage]; cmd != nil {
				delete(endpoints, e.stage)
				explanation = reap(cmd, e.err)
			} else if e.err != nil {
				explanation = "archive stream copy failed"
			}
			if explanation != "" && status == succeeded {
				status, stage, message = failed, e.stage, explanation
			}
		}
		if status != succeeded && stop != nil {
			stop = nil
			for endpoint, cmd := range endpoints {
				if err := stopProcessGroup(cmd); err != nil && status == cancelled {
					status, stage, message = failed, endpoint, "cannot stop transfer endpoint process group"
				}
			}
			// Unblock the relay even if a process outside either group inherited a pipe.
			s.close()
		}
	}

	if status == failed {
		slog.Warn("file transfer failed", "component", "gateway", "job", j.snapshot.Job, "stage", stage,
			"error", message, "pull_stderr", s.pullStderr.Take(), "push_stderr", s.pushStderr.Take())
	}
	j.finish(status, stage, message)
}

func (j *job) finish(status, stage, message string) {
	j.mu.Lock()
	j.snapshot.Status, j.snapshot.Stage, j.snapshot.Error = status, stage, message
	// The target may have created directories before accepting archive data.
	j.snapshot.Partial = status != succeeded
	close(j.done)
	j.notifyProgress()
	j.mu.Unlock()
}

func reap(cmd *exec.Cmd, observedErr error) string {
	var stopErr error
	if observedErr == nil {
		// The leader's PID is reserved until Wait reaps it. Clear descendants
		// in its group while that ID is still ours to signal.
		stopErr = stopProcessGroup(cmd)
	} else {
		_ = cmd.Process.Kill()
	}
	err := cmd.Wait()
	if observedErr != nil || cmd.ProcessState == nil {
		return "cannot confirm transfer endpoint exit"
	}
	if stopErr != nil {
		return "cannot stop transfer endpoint process group"
	}
	// ErrWaitDelay follows a successful exit when the diagnostic pipe
	// remains open. The archive relay tracks its own copy errors.
	if err == nil || errors.Is(err, exec.ErrWaitDelay) {
		return ""
	}
	if code := cmd.ProcessState.ExitCode(); code > 0 {
		return fmt.Sprintf("transfer endpoint exited with status %d", code)
	}
	if cmd.ProcessState.ExitCode() < 0 {
		return "transfer endpoint terminated by a signal"
	}
	return "cannot read transfer endpoint diagnostics"
}

type countingWriter struct {
	job *job
	out io.Writer
}

func (w countingWriter) Write(p []byte) (int, error) {
	n, err := w.out.Write(p)
	if n != 0 {
		w.job.mu.Lock()
		w.job.snapshot.BytesTransferred += int64(n)
		w.job.notifyProgress()
		w.job.mu.Unlock()
	}
	return n, err
}

// Caller holds j.mu. Allocate a new notification only when a waiter needs one.
func (j *job) notifyProgress() {
	if j.progress != nil {
		close(j.progress)
		j.progress = nil
	}
}

func (j *job) summary() Snapshot {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.snapshot
}

func (j *job) cancel() Snapshot {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.snapshot.Status == running && !j.snapshot.CancelRequested {
		j.snapshot.CancelRequested = true
		close(j.stop)
	}
	return j.snapshot
}

func (j *job) wait(ctx context.Context, yield time.Duration, completion bool) Snapshot {
	j.mu.Lock()
	if j.snapshot.Status != running || yield <= 0 || ctx.Err() != nil {
		s := j.snapshot
		j.mu.Unlock()
		return s
	}
	ready := j.done
	if !completion {
		if j.progress == nil {
			j.progress = make(chan struct{})
		}
		ready = j.progress
	}
	j.mu.Unlock()
	timer := time.NewTimer(yield)
	defer timer.Stop()
	select {
	case <-ready:
	case <-timer.C:
	case <-ctx.Done():
	}
	return j.summary()
}
