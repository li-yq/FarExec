//go:build linux

package transfer

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func shCmd(script string, args ...string) *exec.Cmd {
	return exec.Command("/bin/sh", append([]string{"-c", script, "test-sh"}, args...)...)
}

func TestTransferStreamProgressAndContext(t *testing.T) {
	m := New()
	defer m.Close()

	dir := t.TempDir()
	dst := filepath.Join(dir, "out.bin")
	payload := bytes.Repeat([]byte{0x00, 0x7f, 0xff, '\n'}, 4096)
	srcFile := filepath.Join(dir, "in.bin")
	if err := os.WriteFile(srcFile, payload, 0600); err != nil {
		t.Fatal(err)
	}

	snap, err := m.Start(t.Context(),
		shCmd(`cat "$1"`, srcFile),
		shCmd(`cat > "$1"`, dst),
		5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != succeeded || snap.BytesTransferred != int64(len(payload)) ||
		snap.Partial || snap.Stage != "" || snap.Error != "" || snap.CancelRequested ||
		!strings.HasPrefix(snap.Job, "transfer://") {
		t.Fatalf("unexpected completed snapshot: %+v", snap)
	}
	got, err := os.ReadFile(dst)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch: got %d bytes (%v), want %d", len(got), err, len(payload))
	}

	// Gate-controlled stream to test Start yield expiry, ctx cancellation,
	// wait_for="output" progress wakeup, and wait_for="completion".
	gate1 := filepath.Join(dir, "gate1")
	gate2 := filepath.Join(dir, "gate2")
	for _, fifo := range []string{gate1, gate2} {
		if err := unix.Mkfifo(fifo, 0600); err != nil {
			t.Fatal(err)
		}
	}
	// Keep write ends open in test or let script open read end; opening via "<" blocks until writer writes and closes.
	streamDst := filepath.Join(dir, "streamed")
	startCtx, cancelStart := context.WithCancel(t.Context())
	defer cancelStart()

	go func() {
		time.Sleep(25 * time.Millisecond)
		cancelStart()
	}()
	runningSnap, err := m.Start(startCtx,
		shCmd(`IFS= read -r _ < "$1"; printf 'first'; IFS= read -r _ < "$2"; printf 'second'`, gate1, gate2),
		shCmd(`cat > "$1"`, streamDst),
		2*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	if runningSnap.Status != running || runningSnap.BytesTransferred != 0 {
		t.Fatalf("expected running snapshot after ctx cancel: %+v", runningSnap)
	}

	// Poll with yield=0 returns immediately.
	imm, err := m.Poll(t.Context(), runningSnap.Job, 0, "")
	if err != nil || imm.Status != running {
		t.Fatalf("zero-yield poll = (%+v, %v)", imm, err)
	}

	// Canceling Poll ctx stops only waiting, not the job.
	pollCtx, cancelPoll := context.WithCancel(t.Context())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancelPoll()
	}()
	if afterCancel, err := m.Poll(pollCtx, runningSnap.Job, 5*time.Second, "completion"); err != nil || afterCancel.Status != running {
		t.Fatalf("poll after ctx cancel = (%+v, %v)", afterCancel, err)
	}

	// wait_for="output" wakes promptly when first bytes flow.
	pollOut := make(chan Snapshot, 1)
	go func() {
		s, err := m.Poll(t.Context(), runningSnap.Job, 5*time.Second, "output")
		if err == nil {
			pollOut <- s
		}
	}()
	time.Sleep(20 * time.Millisecond)
	if err := os.WriteFile(gate1, []byte("go\n"), 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-pollOut:
		if s.Status != running || s.BytesTransferred != int64(len("first")) {
			t.Fatalf("wait_for=output snapshot = %+v", s)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("wait_for=output did not wake on progress")
	}

	// wait_for="completion" ignores intermediate bytes until yield expires or transfer ends.
	if err := os.WriteFile(gate2, []byte("go\n"), 0600); err != nil {
		t.Fatal(err)
	}
	done, err := m.Poll(t.Context(), runningSnap.Job, 5*time.Second, "completion")
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != succeeded || done.BytesTransferred != int64(len("firstsecond")) || done.Partial {
		t.Fatalf("final snapshot = %+v", done)
	}
	if data, err := os.ReadFile(streamDst); err != nil || string(data) != "firstsecond" {
		t.Fatalf("streamed data = %q (%v)", data, err)
	}

	// Poll validation errors.
	for _, tc := range []struct {
		ref     string
		yield   time.Duration
		waitFor string
	}{
		{done.Job, -1, ""},
		{done.Job, 0, "invalid"},
		{"transfer://unknown/job", 0, ""},
	} {
		if _, err := m.Poll(t.Context(), tc.ref, tc.yield, tc.waitFor); err == nil {
			t.Errorf("Poll(%q, %v, %q) unexpectedly succeeded", tc.ref, tc.yield, tc.waitFor)
		}
	}
}

func TestTransferSucceedsWhenDescendantHoldsStderr(t *testing.T) {
	setsid, err := exec.LookPath("setsid")
	if err != nil {
		t.Skip("setsid is required to keep stderr open outside the endpoint process group")
	}
	m := New()
	defer m.Close()
	marker := filepath.Join(t.TempDir(), "ready")
	// The detached child inherits stderr. Wait for its marker before exiting
	// the pull endpoint so cleanup of the endpoint group cannot kill it.
	pull := shCmd(`
"$1" /bin/sh -c 'touch "$1"; exec sleep 3' detached "$2" </dev/null >/dev/null &
while [ ! -e "$2" ]; do sleep 0.01; done
printf payload
`, setsid, marker)
	push := shCmd(`test "$(cat)" = payload`)
	got, err := m.Start(t.Context(), pull, push, 5*time.Second)
	if err != nil || got.Status != succeeded || got.BytesTransferred != 7 || got.Partial {
		t.Fatalf("transfer = %+v, %v", got, err)
	}
}

func TestTransferFailuresAndHeavyStderr(t *testing.T) {
	m := New()
	defer m.Close()

	// 1. Early push failure while pull is idle must not deadlock and must stop pull.
	before := time.Now()
	early, err := m.Start(t.Context(),
		shCmd(`exec sleep 60`),
		shCmd(`exit 5`),
		5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(before) > 3*time.Second || early.Status != failed || early.Stage != "push" || !early.Partial || early.Error == "" {
		t.Fatalf("early push failure = %+v (took %v)", early, time.Since(before))
	}

	// 2. Late pull failure after closing stdout and push exiting 0 must NOT report success.
	late, err := m.Start(t.Context(),
		shCmd(`printf 'chunk'; exec 1>&-; sleep 0.05; exit 7`),
		shCmd(`cat >/dev/null`),
		5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	if late.Status != failed || late.Stage != "pull" || !late.Partial || late.BytesTransferred != 5 || late.Error == "" {
		t.Fatalf("late pull failure = %+v", late)
	}

	// 3. Push closes stdin early on a continuous stream.
	broken, err := m.Start(t.Context(),
		shCmd(`while printf '0123456789abcdef'; do :; done`),
		shCmd(`dd bs=1 count=4 >/dev/null 2>&1; exit 9`),
		5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	if broken.Status != failed || !broken.Partial || broken.Error == "" {
		t.Fatalf("broken push stream = %+v", broken)
	}

	// 4. Pull killed by signal mid-stream.
	killed, err := m.Start(t.Context(),
		shCmd(`printf 'abc'; kill -KILL $$`),
		shCmd(`cat >/dev/null`),
		5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	if killed.Status != failed || killed.Stage != "pull" || !killed.Partial || killed.Error == "" {
		t.Fatalf("killed pull = %+v", killed)
	}

	// 5. Heavy stderr (>256 KiB) on both endpoints must not block or corrupt data.
	dst := filepath.Join(t.TempDir(), "heavy.bin")
	payload := bytes.Repeat([]byte("A"), 64<<10)
	src := filepath.Join(t.TempDir(), "heavy-src.bin")
	if err := os.WriteFile(src, payload, 0600); err != nil {
		t.Fatal(err)
	}
	stderrSpam := `dd if=/dev/zero bs=4096 count=70 2>/dev/null | tr '\000' 'E' >&2`
	heavy, err := m.Start(t.Context(),
		shCmd(stderrSpam+`; cat "$1"`, src),
		shCmd(stderrSpam+`; cat > "$1"`, dst),
		5*time.Second,
	)
	if err != nil {
		t.Fatal(err)
	}
	if heavy.Status != succeeded || heavy.BytesTransferred != int64(len(payload)) || heavy.Partial {
		t.Fatalf("heavy stderr transfer = %+v", heavy)
	}
	if got, err := os.ReadFile(dst); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("heavy stderr corrupted payload: len=%d err=%v", len(got), err)
	}
}

func TestTransferCancelProcessTree(t *testing.T) {
	m := New()
	defer m.Close()

	pidFile := filepath.Join(t.TempDir(), "child.pid")
	snap, err := m.Start(t.Context(),
		shCmd(`(sleep 60) & printf '%s\n' "$!" > "$1"; exec sleep 60`, pidFile),
		shCmd(`cat >/dev/null`),
		0,
	)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Status != running {
		t.Fatalf("unexpected start snapshot: %+v", snap)
	}

	var childPID int
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(pidFile)
		if err == nil && strings.Contains(string(data), "\n") {
			childPID, err = strconv.Atoi(strings.TrimSpace(string(data)))
			if err == nil && childPID > 0 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if childPID <= 0 {
		t.Fatalf("descendant pid file was not populated")
	}

	ack, err := m.Cancel(snap.Job)
	if err != nil {
		t.Fatal(err)
	}
	if !ack.CancelRequested || (ack.Status != running && ack.Status != cancelled) {
		t.Fatalf("cancel ack = %+v", ack)
	}
	done, err := m.Poll(t.Context(), snap.Job, 5*time.Second, "completion")
	if err != nil {
		t.Fatal(err)
	}
	if done.Status != cancelled || !done.Partial || !done.CancelRequested {
		t.Fatalf("cancelled snapshot = %+v", done)
	}

	// Verify descendant in process group was terminated too.
	reapDeadline := time.Now().Add(2 * time.Second)
	for {
		if errors.Is(syscall.Kill(childPID, 0), syscall.ESRCH) {
			break
		}
		if time.Now().After(reapDeadline) {
			_ = syscall.Kill(childPID, syscall.SIGKILL)
			t.Fatalf("descendant PID %d survived transfer cancellation", childPID)
		}
		time.Sleep(10 * time.Millisecond)
	}

	if _, err := m.Cancel("transfer://missing/job"); err == nil {
		t.Fatal("Cancel on unknown job succeeded")
	}
}

func TestTransferListPaginationAndClose(t *testing.T) {
	m := New()

	// Submit 52 tiny jobs to verify default limit (50) and stable cursor pagination.
	var refs []string
	for i := range 52 {
		pull := exec.Command("/bin/true")
		push := exec.Command("/bin/true")
		if i == 1 || i == 50 {
			push = shCmd(`exit 3`)
		}
		s, err := m.Start(t.Context(), pull, push, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		refs = append(refs, s.Job)
	}

	first, cursor, err := m.List("", 0, "")
	if err != nil || len(first) != 50 || cursor == "" {
		t.Fatalf("default List = (%d items, %q, %v), want 50 items and non-empty cursor", len(first), cursor, err)
	}
	if first[0].Job != refs[51] || first[49].Job != refs[2] {
		t.Fatalf("reverse order mismatch: first=%s last=%s", first[0].Job, first[49].Job)
	}

	// Submit a new job between pages; cursor must remain anchored at refs[2].
	newest, err := m.Start(t.Context(), exec.Command("/bin/true"), exec.Command("/bin/true"), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	second, nextCursor, err := m.List("", 0, cursor)
	if err != nil || len(second) != 2 || nextCursor != "" {
		t.Fatalf("second page = (%d items, %q, %v)", len(second), nextCursor, err)
	}
	if second[0].Job != refs[1] || second[1].Job != refs[0] || second[0].Job == newest.Job {
		t.Fatalf("cursor shifted across new submission: %+v", second)
	}

	failedPage, failedCursor, err := m.List(failed, 1, "")
	if err != nil || len(failedPage) != 1 || failedPage[0].Job != refs[50] || failedCursor == "" {
		t.Fatalf("filtered failed page 1 = (%+v, %q, %v)", failedPage, failedCursor, err)
	}
	failedLast, failedEnd, err := m.List(failed, 1, failedCursor)
	if err != nil || len(failedLast) != 1 || failedLast[0].Job != refs[1] || failedEnd != "" {
		t.Fatalf("filtered failed page 2 = (%+v, %q, %v)", failedLast, failedEnd, err)
	}

	for _, tc := range []struct {
		status, cursor string
		limit          int
	}{
		{"unknown", "", 10},
		{"", "", -1},
		{"", "", 101},
		{"", "bogus", 10},
		{succeeded, failedCursor, 10},
	} {
		if _, _, err := m.List(tc.status, tc.limit, tc.cursor); err == nil {
			t.Errorf("List(%q, %d, %q) unexpectedly succeeded", tc.status, tc.limit, tc.cursor)
		}
	}

	// Active transfer must be cancelled and waited on by Close, and new starts rejected.
	active, err := m.Start(t.Context(), shCmd(`exec sleep 60`), shCmd(`cat >/dev/null`), 0)
	if err != nil {
		t.Fatal(err)
	}
	m.Close()
	snap, err := m.Poll(t.Context(), active.Job, 0, "")
	if err != nil || snap.Status != cancelled || !snap.CancelRequested {
		t.Fatalf("snapshot after Close = (%+v, %v)", snap, err)
	}
	if _, err := m.Start(t.Context(), exec.Command("/bin/true"), exec.Command("/bin/true"), 0); !errors.Is(err, errClosed) {
		t.Fatalf("Start after Close = %v, want errClosed", err)
	}
}

func TestTransferExtraFilesOwnership(t *testing.T) {
	openPipePair := func(t *testing.T) (*os.File, *os.File) {
		t.Helper()
		r1, w1, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		_ = w1.Close()
		r2, w2, err := os.Pipe()
		if err != nil {
			_ = r1.Close()
			t.Fatal(err)
		}
		_ = w2.Close()
		return r1, r2
	}
	assertClosed := func(t *testing.T, name string, f *os.File) {
		t.Helper()
		if err := f.Close(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("%s ExtraFile was not closed (Close err=%v)", name, err)
		}
	}

	m := New()
	defer m.Close()

	// 1. Success closes ExtraFiles.
	f1, f2 := openPipePair(t)
	pull := exec.Command("/bin/true")
	push := exec.Command("/bin/true")
	pull.ExtraFiles = []*os.File{f1}
	push.ExtraFiles = []*os.File{f2}
	if _, err := m.Start(t.Context(), pull, push, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	assertClosed(t, "success pull", f1)
	assertClosed(t, "success push", f2)

	// 2. Negative yield closes ExtraFiles.
	f1, f2 = openPipePair(t)
	pull = exec.Command("/bin/true")
	push = exec.Command("/bin/true")
	pull.ExtraFiles = []*os.File{f1}
	push.ExtraFiles = []*os.File{f2}
	if _, err := m.Start(t.Context(), pull, push, -1); err == nil {
		t.Fatal("expected error for negative yield")
	}
	assertClosed(t, "negative yield pull", f1)
	assertClosed(t, "negative yield push", f2)

	// 3. Same command / already-started command closes ExtraFiles.
	f1, _ = openPipePair(t)
	dup := exec.Command("/bin/true")
	dup.ExtraFiles = []*os.File{f1}
	if _, err := m.Start(t.Context(), dup, dup, 0); err == nil {
		t.Fatal("expected error for identical pull and push")
	}
	assertClosed(t, "duplicate cmd", f1)

	started := exec.Command("/bin/true")
	if err := started.Run(); err != nil {
		t.Fatal(err)
	}
	f1, f2 = openPipePair(t)
	started.ExtraFiles = []*os.File{f1}
	push = exec.Command("/bin/true")
	push.ExtraFiles = []*os.File{f2}
	if _, err := m.Start(t.Context(), started, push, 0); err == nil {
		t.Fatal("expected error for already-started command")
	}
	assertClosed(t, "started cmd pull", f1)
	assertClosed(t, "started cmd push", f2)

	// 4. Start failure (nonexistent binary) closes both ExtraFiles.
	f1, f2 = openPipePair(t)
	pull = exec.Command("/nonexistent-farexec-pull")
	push = exec.Command("/bin/true")
	pull.ExtraFiles = []*os.File{f1}
	push.ExtraFiles = []*os.File{f2}
	if _, err := m.Start(t.Context(), pull, push, 0); err == nil {
		t.Fatal("expected start error")
	}
	assertClosed(t, "nonexistent pull", f1)
	assertClosed(t, "nonexistent push", f2)

	// 5. Push start failure after pull already started closes both ExtraFiles and stops pull.
	f1, f2 = openPipePair(t)
	pull = shCmd(`exec sleep 60`)
	push = exec.Command("/nonexistent-farexec-push")
	pull.ExtraFiles = []*os.File{f1}
	push.ExtraFiles = []*os.File{f2}
	if _, err := m.Start(t.Context(), pull, push, 0); err == nil {
		t.Fatal("expected push start error")
	}
	assertClosed(t, "started pull", f1)
	assertClosed(t, "failed push", f2)

	// 6. E2BIG start failure reports argument size limit and closes ExtraFiles.
	f1, f2 = openPipePair(t)
	pull = exec.Command("/bin/true", strings.Repeat("x", 256<<10))
	push = exec.Command("/bin/true")
	pull.ExtraFiles = []*os.File{f1}
	push.ExtraFiles = []*os.File{f2}
	if _, err := m.Start(t.Context(), pull, push, 0); err == nil || !strings.Contains(err.Error(), "argument size limits") {
		t.Fatalf("E2BIG error = %v, want argument size limits", err)
	}
	assertClosed(t, "E2BIG pull", f1)
	assertClosed(t, "E2BIG push", f2)

	// 7. Closed manager closes ExtraFiles.
	m2 := New()
	m2.Close()
	f1, f2 = openPipePair(t)
	pull = exec.Command("/bin/true")
	push = exec.Command("/bin/true")
	pull.ExtraFiles = []*os.File{f1}
	push.ExtraFiles = []*os.File{f2}
	if _, err := m2.Start(t.Context(), pull, push, 0); !errors.Is(err, errClosed) {
		t.Fatalf("Start on closed manager = %v", err)
	}
	assertClosed(t, "closed pull", f1)
	assertClosed(t, "closed push", f2)
}

func TestTransferEvictionKeepsActiveAndCursor(t *testing.T) {
	m := New()
	add := func(status string) *job {
		j := &job{index: len(m.order), snapshot: Snapshot{Job: strconv.Itoa(len(m.order)), Status: status}}
		m.order = append(m.order, j)
		m.jobs[j.snapshot.Job] = j
		return j
	}
	active := add(running)
	old := add(succeeded)
	m.complete(old)
	anchor := add(succeeded)
	m.complete(anchor)
	for range maxCompletedTransfers - 1 {
		m.complete(add(succeeded))
	}
	if len(m.jobs) != maxCompletedTransfers+1 || m.jobs[active.snapshot.Job] != active || m.jobs[old.snapshot.Job] != nil {
		t.Fatal("incorrect retention")
	}
	page, _, err := m.List("", 1, anchor.snapshot.Job+"|")
	if err != nil || len(page) != 1 || page[0].Job != active.snapshot.Job {
		t.Fatalf("page after eviction: %+v %v", page, err)
	}
	if _, _, err := m.List("", 1, old.snapshot.Job+"|"); err == nil {
		t.Fatal("expired cursor accepted")
	}
}
