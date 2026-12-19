package slurm

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"reflect"
	"slices"
	"strconv"
	"time"

	"farexec/internal/instance"
	"farexec/internal/jobs"
)

// ArchiveCheck covers all on-disk executors, even ones removed from the config.
// Do not use the paginated list or a connection's cached refresh results.
func ArchiveCheck(ctx context.Context, store *instance.Store) instance.ArchiveCheck {
	return func(name string) (func() error, error) {
		before, err := archiveRecords(ctx, store, name)
		if err != nil {
			return nil, err
		}
		for executor, records := range before {
			b := archiveBackend(store, executor)
			observedAt := time.Now()
			observations := b.observe(ctx, slices.Collect(maps.Values(records)))
			for _, r := range records {
				obs := observations[r.key()]
				if obs.err != nil {
					return nil, fmt.Errorf("cannot verify Slurm job %s: %w", r.ID, obs.err)
				}
				if len(obs.queue) == 0 && len(obs.accounting) == 0 {
					// A lost receipt need not be classified as a failed submission.
					// Allow time for outstanding submissions and accounting propagation.
					if observedAt.Before(r.SubmittedAt.Add(submitSlack)) || observedAt.Before(r.ObservedAt.Add(submitSlack)) {
						return nil, fmt.Errorf("recent Slurm job %s is unconfirmed; retry archive later", r.ID)
					}
					continue
				}
				status, err := b.applyObservation(ctx, r, observedAt, obs)
				if err != nil {
					return nil, fmt.Errorf("cannot verify Slurm job %s: %w", r.ID, err)
				}
				if !jobs.Terminal(status) {
					return nil, fmt.Errorf("Slurm job %s is still active", r.ID)
				}
			}
		}
		return func() error {
			current, err := archiveRecords(ctx, store, name)
			if err != nil {
				return err
			}
			for executor, records := range current {
				for _, r := range records {
					if previous, ok := before[executor][r.ID]; !ok || !reflect.DeepEqual(previous, r) {
						return errors.New("Slurm activity changed during archive; retry")
					}
				}
			}
			return ctx.Err()
		}, nil
	}
}

func archiveBackend(store *instance.Store, name string) *Backend {
	return &Backend{store: store, name: name, uid: strconv.Itoa(os.Geteuid()), archiveProbe: true}
}

func archiveRecords(ctx context.Context, store *instance.Store, name string) (map[string]map[string]record, error) {
	path, err := store.JobInstanceDir(name, false)
	if err != nil {
		return nil, err
	}
	dir, err := openStorage(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, errStorage
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return nil, errStorage
	}
	result := make(map[string]map[string]record)
	for _, executor := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b := archiveBackend(store, executor)
		ids, err := b.bucketNames(name, activeBucket)
		if err != nil {
			return nil, errStorage
		}
		for _, id := range ids {
			r, err := b.load(jobKey{instance: name, id: id})
			if err != nil {
				return nil, errStorage
			}
			if r.Rejected || jobs.Terminal(r.Status) {
				continue
			}
			if result[executor] == nil {
				result[executor] = make(map[string]record)
			}
			result[executor][id] = r
		}
	}
	return result, nil
}

// A changed comment or a reused ID cannot establish absence.
func conflictingIdentity(r record, rows []schedulerRow) bool {
	for _, row := range rows {
		if (row.comment == r.Comment || row.id == r.NativeID) && !matches(r, row) {
			return true
		}
	}
	return false
}
