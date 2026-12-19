package slurm

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"farexec/internal/jobs"
)

func archiveRun(t *testing.T, b *Backend) error {
	t.Helper()
	_, err := b.store.HandleWithArchiveCheck("instance.archive", []byte(`{"instance":"run"}`), ArchiveCheck(t.Context(), b.store))
	return err
}

func TestArchiveSubmissionAndQueue(t *testing.T) {
	f := newFixture(t)
	a, b := f.backend(t), f.backend(t)
	// The submitting executor need not be in the archiver's current config.
	a.name = "retired"
	f.write(t, "sbatch", `#!/bin/sh
cd "$FAREXEC_SLURM_FIXTURE"
touch entered
while [ ! -f resume ]; do sleep .01; done
echo '182;alpha'
`)
	submitted := make(chan jobs.Snapshot, 1)
	go func() {
		r, _ := a.Start(t.Context(), jobs.StartParams{Instance: "run", Command: "true"})
		submitted <- r
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(f.dir, "entered")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("submission did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	err := archiveRun(t, b)
	f.write(t, "resume", "")
	r := <-submitted
	if err == nil || !strings.Contains(err.Error(), "busy") || r.Status != jobs.Queued {
		t.Fatalf("during submission: %v %+v", err, r)
	}
	for _, state := range []string{"PENDING", "RUNNING"} {
		f.queueRows(t, "182", state, r.JobID, r.SubmittedAt)
		if err := archiveRun(t, b); err == nil || !strings.Contains(err.Error(), "active") {
			t.Fatalf("%s: %v", state, err)
		}
	}
	f.queueRows(t, "182", "RUNNING", "different", r.SubmittedAt)
	if err := archiveRun(t, b); err == nil || !strings.Contains(err.Error(), "identity") {
		t.Fatalf("changed identity: %v", err)
	}
	f.write(t, "squeue.out", "")
	f.accountingRows(t, "182", "COMPLETED", "0:0", r.JobID, r.SubmittedAt)
	if err := archiveRun(t, b); err != nil {
		t.Fatal(err)
	}
	f.write(t, "squeue.fail", "down")
	if err := archiveRun(t, b); err != nil {
		t.Fatalf("repeated archive: %v", err)
	}
	if _, err := a.Start(t.Context(), jobs.StartParams{Instance: "run", Command: "true"}); err == nil {
		t.Fatal("submission after archive")
	}
	got, err := a.List(t.Context(), jobs.ListQuery{Instance: "run"})
	if err != nil || len(got) != 1 || got[0].Status != jobs.Exited {
		t.Fatalf("history: %+v %v", got, err)
	}
}

func TestArchiveLostReceipt(t *testing.T) {
	f := newFixture(t)
	b := f.backend(t)
	if _, err := b.Start(t.Context(), jobs.StartParams{Instance: "run", Command: "true"}); err == nil {
		t.Fatal("expected unknown receipt")
	}
	if err := archiveRun(t, b); err == nil || !strings.Contains(err.Error(), "recent") {
		t.Fatalf("recent submission: %v", err)
	}
	records, err := b.activeRecords(t.Context(), []string{"run"})
	if err != nil || len(records) != 1 {
		t.Fatalf("records %v %v", records, err)
	}
	r := records[0]
	// Backdate the intent and its date-prefixed ID together, including across midnight.
	old := r.ID
	r.SubmittedAt = time.Now().Add(-2 * submitSlack)
	r.ID = jobDay(r.SubmittedAt) + old[len(jobDateLayout):]
	r.Comment = "farexec-" + r.ID
	dir, err := b.jobDir(jobKey{"run", old})
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if err := saveRecord(dir, r); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(f.root, "run", "jobs", b.name, activeBucket)
	if old != r.ID {
		if err := os.Rename(filepath.Join(parent, old), filepath.Join(parent, r.ID)); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"squeue.fail", "sacct.fail", "squeue.out", "sacct.out"} {
		f.write(t, name, "broken")
		if err := archiveRun(t, b); err == nil {
			t.Fatalf("accepted %s", name)
		}
		if strings.HasSuffix(name, "fail") {
			if err := os.Remove(filepath.Join(f.dir, name)); err != nil {
				t.Fatal(err)
			}
		} else {
			f.write(t, name, "")
		}
	}
	if err := archiveRun(t, b); err != nil {
		t.Fatal(err)
	}
	saved, err := b.lookup(r.key())
	if err != nil || saved.Status != "" || saved.Rejected {
		t.Fatalf("invented outcome: %+v %v", saved, err)
	}
}

func TestArchiveRechecksNewWork(t *testing.T) {
	f := newFixture(t)
	a, b := f.backend(t), f.backend(t)
	f.write(t, "sbatch.out", "217;alpha\n")
	check := func(name string) (func() error, error) {
		recheck, err := ArchiveCheck(t.Context(), a.store)(name)
		if err != nil {
			return nil, err
		}
		startJob(t, b)
		return recheck, nil
	}
	_, err := a.store.HandleWithArchiveCheck("instance.archive", []byte(`{"instance":"run"}`), check)
	if err == nil || !strings.Contains(err.Error(), "changed") {
		t.Fatalf("new submission: %v", err)
	}
	if _, err := a.store.Handle("instance.archive", []byte(`{"instance":"run"}`)); err == nil {
		t.Fatalf("unchecked archive: %v", err)
	}
}
