package local

import (
	"context"
	"io"
	"os"
	"os/exec"
	"strconv"
	"sync"
	"time"

	"farexec/internal/rpc"
)

type status string

const (
	running   status = "running"
	exited    status = "exited"
	cancelled status = "cancelled"
	timedOut  status = "timed_out"
)

type snapshot struct {
	Instance        string `json:"instance"`
	JobID           string `json:"job_id"`
	Status          status `json:"status"`
	ExitCode        *int   `json:"exit_code"`
	Output          string `json:"output"`
	NextCursor      string `json:"next_cursor"`
	OutputEOF       bool   `json:"output_eof"`
	CancelRequested bool   `json:"cancel_requested"`
	Truncated       bool   `json:"truncated,omitempty"`
}

type job struct {
	instance  string
	id        string
	index     int
	cmd       *exec.Cmd
	startedAt time.Time
	output    *os.File
	release   func()

	mu              sync.Mutex
	changed         chan struct{}
	finished        chan struct{}
	status          status
	stopReason      status
	exitCode        *int
	cancelRequested bool
	logs            logRing
	outputEOF       bool
}

func startJob(instance string, cmd *exec.Cmd, release func()) (*job, error) {
	if err := prepareProcess(cmd); err != nil {
		return nil, err
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, rpc.PublicError("cannot open local job output pipe")
	}
	cmd.Stdout, cmd.Stderr = writer, writer
	err = cmd.Start()
	startedAt := time.Now()
	_ = writer.Close()
	if err != nil {
		_ = reader.Close()
		return nil, rpc.PublicError("cannot start local sandbox")
	}
	return &job{
		instance: instance, cmd: cmd, startedAt: startedAt, output: reader, release: release,
		status: running, changed: make(chan struct{}), finished: make(chan struct{}),
	}, nil
}

func (j *job) run(timeout time.Duration) {
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		defer j.output.Close()
		_, _ = io.Copy(j, j.output)
		j.mu.Lock()
		j.logs.finish()
		j.outputEOF = true
		j.notify()
		j.mu.Unlock()
	}()
	if timeout > 0 {
		timer := time.AfterFunc(time.Until(j.startedAt.Add(timeout)), func() { j.stop(timedOut) })
		defer timer.Stop()
	}

	observedExit := waitForExit(j.cmd)
	j.mu.Lock()
	if observedExit {
		// The unreaped leader still owns the group ID. Stop any remaining
		// members before Wait releases it for reuse.
		killProcessGroup(j.cmd)
	} else {
		_ = j.cmd.Process.Kill()
	}
	_ = j.cmd.Wait()
	j.release()
	j.status = exited
	if j.stopReason != "" {
		j.status = j.stopReason
	}
	if code := j.cmd.ProcessState.ExitCode(); code >= 0 {
		j.exitCode = &code
	}
	close(j.finished)
	j.notify()
	j.mu.Unlock()

	// A stray writer must not keep shutdown waiting indefinitely after the
	// sandbox has gone. Buffered output is still drained before the deadline.
	_ = j.output.SetReadDeadline(time.Now().Add(time.Second))
	<-drained
}

// Write receives the merged stdout and stderr byte stream.
func (j *job) Write(p []byte) (int, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	end := j.logs.end
	j.logs.write(p)
	if j.logs.end != end {
		j.notify()
	}
	return len(p), nil
}

func (j *job) notify() {
	close(j.changed)
	j.changed = make(chan struct{})
}

func (j *job) stop(reason status) snapshot {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.status == running && (j.stopReason != "" || !processExited(j.cmd)) {
		if reason == cancelled {
			j.cancelRequested = true
		}
		if j.stopReason == "" {
			j.stopReason = reason
			killProcessGroup(j.cmd)
		}
	}
	return j.summary()
}

// summary returns job metadata without consuming any output. The caller holds
// mu or has exclusive access to the job before publishing it.
func (j *job) summary() snapshot {
	return snapshot{
		Instance: j.instance, JobID: j.id, Status: j.status, ExitCode: j.exitCode,
		NextCursor: "0", OutputEOF: j.outputEOF && j.logs.end == 0,
		CancelRequested: j.cancelRequested,
	}
}

func (j *job) poll(ctx context.Context, cursor uint64, wait time.Duration, completion bool) (snapshot, error) {
	var deadline <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		deadline = timer.C
	}
	for {
		if err := ctx.Err(); err != nil {
			return snapshot{}, err
		}
		j.mu.Lock()
		if !j.logs.validCursor(cursor) {
			j.mu.Unlock()
			return snapshot{}, errLogCursor
		}
		ready := j.status != running || (!completion && cursor < j.logs.end)
		if ready || deadline == nil {
			s := j.summary()
			output, end, truncated := j.logs.read(cursor)
			s.Output, s.NextCursor, s.Truncated = output, strconv.FormatUint(end, 10), truncated
			s.OutputEOF = j.outputEOF && end == j.logs.end
			j.mu.Unlock()
			return s, nil
		}
		changed := j.changed
		if completion {
			changed = j.finished
		}
		j.mu.Unlock()
		select {
		case <-changed:
		case <-deadline:
			deadline = nil
		case <-ctx.Done():
			return snapshot{}, ctx.Err()
		}
	}
}
