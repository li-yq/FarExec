package slurm

import (
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"
	"time"

	"farexec/internal/jobs"
)

func (b *Backend) listInstances(name string) ([]string, error) {
	if name != "" {
		return []string{name}, nil
	}
	return b.store.JobInstances()
}

func (b *Backend) bucketKeys(ctx context.Context, instances []string, bucket string, visit func(jobKey)) error {
	for _, name := range instances {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := b.bucketNames(name, bucket)
		if err != nil {
			return storageError(err)
		}
		for _, id := range names {
			if validJobID.MatchString(id) {
				visit(jobKey{instance: name, id: id})
			}
		}
	}
	return nil
}

func (b *Backend) bucketNames(instance, bucket string) ([]string, error) {
	_, dir, err := b.executorDir(instance, false)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	parent, err := openDir(dir, bucket, false)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	return parent.Readdirnames(-1)
}

func (b *Backend) activeRecords(ctx context.Context, instances []string) ([]record, error) {
	var keys []jobKey
	if err := b.bucketKeys(ctx, instances, activeBucket, func(key jobKey) {
		keys = append(keys, key)
	}); err != nil {
		return nil, err
	}
	var records []record
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dir, err := b.jobDir(key)
		if err != nil {
			return nil, err
		}
		r, err := b.readRecord(dir, key)
		_ = dir.Close()
		if errors.Is(err, os.ErrNotExist) {
			// Submission preparation has not published the record yet.
			continue
		}
		if err != nil {
			return nil, errStorage
		}
		records = append(records, r)
	}
	return records, nil
}

func (b *Backend) List(ctx context.Context, query jobs.ListQuery) ([]jobs.Snapshot, error) {
	instances, err := b.listInstances(query.Instance)
	if err != nil {
		return nil, storageError(err)
	}
	active, err := b.activeRecords(ctx, instances)
	if err != nil {
		return nil, err
	}
	waits := make(map[<-chan struct{}]struct{})
	for _, r := range active {
		if r.Rejected || jobs.Terminal(r.Status) {
			b.moveToDone(r.key())
		} else if done, _ := b.requestRefresh(r); done != nil {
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
	seen := make(map[jobKey]bool, len(active))
	var snapshots []jobs.Snapshot
	for _, r := range active {
		current, err := b.load(r.key())
		if err != nil {
			return nil, err
		}
		seen[r.key()] = true
		if current.Rejected {
			continue
		}
		_, pollError := b.refreshState(current)
		if current.Status == "" && pollError == "" {
			pollError = errUnconfirmed.Error()
		}
		if snapshot := current.snapshot(pollError); query.Matches(snapshot) {
			snapshots = append(snapshots, snapshot)
		}
	}

	if query.Status == "active" || query.Status == jobs.Queued || query.Status == jobs.Running {
		return query.Page(snapshots), nil
	}
	return b.listDone(ctx, query, instances, seen, snapshots)
}

func (b *Backend) listDone(ctx context.Context, query jobs.ListQuery, instances []string, seen map[jobKey]bool, snapshots []jobs.Snapshot) ([]jobs.Snapshot, error) {
	through := ""
	if query.After != nil {
		through = jobDay(query.After.SubmittedAt)
	}
	byDay := make(map[string][]jobKey)
	if err := b.bucketKeys(ctx, instances, doneBucket, func(key jobKey) {
		day := key.id[:len(jobDateLayout)]
		if !seen[key] && (through == "" || day <= through) {
			byDay[day] = append(byDay[day], key)
		}
	}); err != nil {
		return nil, err
	}

	snapshots = query.Page(snapshots)
	for _, day := range slices.SortedFunc(maps.Keys(byDay), func(a, b string) int {
		return strings.Compare(b, a)
	}) {
		if query.Limit > 0 && len(snapshots) == query.Limit &&
			day < jobDay(snapshots[len(snapshots)-1].SubmittedAt) {
			break
		}
		for _, key := range byDay[day] {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			r, err := b.load(key)
			if err != nil {
				return nil, err
			}
			if !r.Rejected {
				if snapshot := r.snapshot(""); query.Matches(snapshot) {
					snapshots = append(snapshots, snapshot)
				}
			}
		}
		snapshots = query.Page(snapshots)
	}
	return snapshots, nil
}

func jobDay(t time.Time) string { return t.UTC().Format(jobDateLayout) }
