package transfer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"runtime"
	"syscall"
	"time"

	"farexec/internal/diagnostics"
)

// Source and Target run until their data and final execution status are known.
// The caller owns the relay streams and closes them on cancellation.
type Source func(context.Context, io.Writer) error
type Target func(context.Context, io.ReadCloser) error

func (m *Manager) StartStreams(ctx context.Context, pull Source, push Target, cleanup func(), yield time.Duration) (Snapshot, error) {
	if yield < 0 || pull == nil || push == nil {
		cleanup()
		return Snapshot{}, errors.New("invalid transfer endpoints or yield")
	}
	deadline := time.Now().Add(yield)
	if err := m.reserve(); err != nil {
		cleanup()
		return Snapshot{}, err
	}
	j, err := m.run(func(j *job) { defer cleanup(); j.runStreams(pull, push) })
	if err != nil {
		return Snapshot{}, err
	}
	return j.wait(ctx, time.Until(deadline), true), nil
}

func (j *job) runStreams(pull Source, push Target) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	events := make(chan event, 2)
	go func() {
		err := pull(ctx, countingWriter{j, writer})
		events <- event{"pull", err}
		_ = writer.CloseWithError(err)
	}()
	go func() {
		err := push(ctx, reader)
		events <- event{"push", err}
		_ = reader.CloseWithError(err)
	}()
	status, stage, message := succeeded, "", ""
	stop := j.stop
	for pending := 2; pending > 0; {
		select {
		case <-stop:
			if status == succeeded {
				status = cancelled
			}
		case e := <-events:
			pending--
			if e.err != nil && status == succeeded {
				status, stage, message = failed, e.stage, e.err.Error()
			}
		}
		if status != succeeded && stop != nil {
			stop = nil
			cancel()
			_ = reader.Close()
			_ = writer.Close()
		}
	}
	if status == failed {
		slog.Warn("file transfer failed", "job", j.snapshot.Job, "stage", stage, "error", message)
	}
	j.finish(status, stage, message)
}

// CloseCommand releases the descriptors of an unstarted endpoint.
func CloseCommand(cmd *exec.Cmd) { closeExtraFiles(cmd) }

// PullCommand streams stdout and waits for the process result. Canceling ctx
// closes the output pipe even if a descendant inherited its writer.
func PullCommand(ctx context.Context, cmd *exec.Cmd, out io.Writer) error {
	defer closeExtraFiles(cmd)
	reader, writer, err := os.Pipe()
	if err != nil {
		return errors.New("cannot open pull pipe")
	}
	defer reader.Close()
	defer writer.Close()
	cmd.Stdout = writer
	wait, err := startEndpoint(ctx, cmd, "pull", nil)
	if err != nil {
		return err
	}
	_ = writer.Close()
	unblock := context.AfterFunc(ctx, func() { _ = reader.Close() })
	defer unblock()
	_, copyErr := io.Copy(out, reader)
	if copyErr != nil {
		_ = reader.Close()
		wait.cancel()
	}
	return endpointResult(ctx, wait, copyErr)
}

// PushCommand writes stdin, then waits for the process. interrupt must unblock
// a pending read from in if the process fails. HTTP handlers drain tar padding
// after the extractor closes stdin, through the end of the request body.
func PushCommand(ctx context.Context, cmd *exec.Cmd, in io.Reader, interrupt func(), drain bool) error {
	defer closeExtraFiles(cmd)
	reader, writer, err := os.Pipe()
	if err != nil {
		return errors.New("cannot open push pipe")
	}
	defer reader.Close()
	defer writer.Close()
	cmd.Stdin = reader
	wait, err := startEndpoint(ctx, cmd, "push", interrupt)
	if err != nil {
		return err
	}
	_ = reader.Close()
	_, copyErr := io.Copy(writer, in)
	_ = writer.Close()
	if drain && errors.Is(copyErr, syscall.EPIPE) {
		_, copyErr = io.Copy(io.Discard, in)
	}
	if copyErr != nil {
		wait.cancel()
	}
	return endpointResult(ctx, wait, copyErr)
}

type endpointWait struct {
	done   <-chan string
	cancel context.CancelFunc
}

func startEndpoint(ctx context.Context, cmd *exec.Cmd, stage string, interrupt func()) (endpointWait, error) {
	if err := ctx.Err(); err != nil {
		return endpointWait{}, err
	}
	if err := prepareProcess(cmd); err != nil {
		return endpointWait{}, err
	}
	stderr := &diagnostics.Stderr{}
	cmd.Stderr = stderr
	// Keep the starting OS thread alive until bwrap is reaped. Its parent-death
	// signal is tied to the thread that called Start.
	lifetime, cancel := context.WithCancel(ctx)
	started := make(chan error, 1)
	done := make(chan string, 1)
	go func() {
		runtime.LockOSThread()
		defer runtime.UnlockOSThread()
		err := startProcess(cmd, stage)
		started <- err
		if err != nil {
			return
		}
		exited := make(chan error, 1)
		go func() { exited <- observeExit(cmd) }()
		var observed error
		select {
		case observed = <-exited:
		case <-lifetime.Done():
			_ = stopProcessGroup(cmd)
			observed = <-exited
		}
		message := reap(cmd, observed)
		if message != "" {
			if interrupt != nil {
				interrupt()
			}
			slog.Warn("transfer endpoint failed", "stage", stage, "error", message, "stderr", stderr.Take())
		}
		done <- message
	}()
	if err := <-started; err != nil {
		cancel()
		return endpointWait{}, err
	}
	return endpointWait{done, cancel}, nil
}

func endpointResult(ctx context.Context, wait endpointWait, copyErr error) error {
	defer wait.cancel()
	message := <-wait.done
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case message != "":
		return errors.New(message)
	case copyErr != nil:
		return errors.New("archive stream copy failed")
	default:
		return nil
	}
}
