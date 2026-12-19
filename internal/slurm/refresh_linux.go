package slurm

import (
	"context"
	"sort"
	"strings"
	"time"

	"farexec/internal/jobs"
)

const refreshInterval = 5 * time.Second

type refreshEntry struct {
	done     chan struct{}
	next     time.Time
	failures int
	message  string
	failedAt time.Time
}

// Another Executor can publish a newer observation during our backoff.
func (e *refreshEntry) reconcile(r record) {
	if e.message != "" && r.ObservedAt.After(e.failedAt) {
		e.message = ""
		e.failures = 0
		e.next = r.ObservedAt.Add(refreshInterval)
	}
}

func (b *Backend) requestRefresh(r record) (<-chan struct{}, string) {
	if jobs.Terminal(r.Status) {
		return nil, ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.lifetime.Err() != nil {
		return nil, "Slurm executor is stopping"
	}
	entry := b.refresh[r.key()]
	if entry == nil {
		entry = &refreshEntry{}
		b.refresh[r.key()] = entry
	}
	entry.reconcile(r)
	if entry.done == nil && !time.Now().Before(entry.next) {
		entry.done = make(chan struct{})
		b.pending = append(b.pending, r)
		if !b.worker {
			b.worker = true
			b.workers.Go(b.refreshWorker)
		}
	}
	return entry.done, entry.message
}

func (b *Backend) refreshState(r record) (<-chan struct{}, string) {
	if jobs.Terminal(r.Status) {
		return nil, ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if entry := b.refresh[r.key()]; entry != nil {
		entry.reconcile(r)
		return entry.done, entry.message
	}
	return nil, ""
}

func (b *Backend) refreshWorker() {
	for {
		// Let concurrent polls join the same per-cluster query.
		time.Sleep(10 * time.Millisecond)
		b.mu.Lock()
		pending := b.pending
		b.pending = nil
		if len(pending) == 0 {
			b.worker = false
			b.mu.Unlock()
			return
		}
		b.mu.Unlock()

		ctx, stop := context.WithTimeout(b.lifetime, 30*time.Second)
		attempt := time.Now()
		outcomes := b.queryBatch(ctx, pending)
		stop()
		b.mu.Lock()
		for _, r := range pending {
			entry := b.refresh[r.key()]
			err := outcomes.errors[r.key()]
			entry.message = ""
			delay := refreshInterval
			if err != nil {
				entry.failedAt = attempt
				entry.message = err.Error()
				delay = min(time.Minute, refreshInterval<<entry.failures)
				entry.failures = min(4, entry.failures+1)
			} else {
				entry.failures = 0
			}
			entry.next = time.Now().Add(delay)
			close(entry.done)
			entry.done = nil
			if err == nil && jobs.Terminal(outcomes.status[r.key()]) {
				delete(b.refresh, r.key())
			}
		}
		b.mu.Unlock()
	}
}

type observations struct {
	queue, accounting []schedulerRow
	err               error
}

type batchResult struct {
	errors map[jobKey]error
	status map[jobKey]string
}

func (b *Backend) queryBatch(ctx context.Context, pending []record) batchResult {
	observedAt := time.Now()
	perJob := b.observe(ctx, pending)
	result := batchResult{errors: make(map[jobKey]error), status: make(map[jobKey]string)}
	for _, r := range pending {
		err := perJob[r.key()].err
		if err == nil {
			result.status[r.key()], err = b.applyObservation(ctx, r, observedAt, perJob[r.key()])
		}
		result.errors[r.key()] = err
	}
	return result
}

func (b *Backend) observe(ctx context.Context, pending []record) map[jobKey]*observations {
	groups := make(map[string][]record)
	perJob := make(map[jobKey]*observations)
	for _, r := range pending {
		perJob[r.key()] = &observations{}
		if r.Cluster == "" && len(r.SubmissionClusters) != 0 {
			seen := make(map[string]bool)
			for _, cluster := range r.SubmissionClusters {
				if !seen[cluster] {
					groups[cluster] = append(groups[cluster], r)
					seen[cluster] = true
				}
			}
			continue
		}
		groups[r.Cluster] = append(groups[r.Cluster], r)
	}
	for cluster, group := range groups {
		b.queryGroup(ctx, cluster, group, perJob)
	}

	return perJob
}

func (b *Backend) queryGroup(ctx context.Context, cluster string, group []record, perJob map[jobKey]*observations) {
	queueRows, err := b.queue(ctx, cluster)
	if err != nil {
		for _, r := range group {
			perJob[r.key()].err = err
		}
		return
	}
	var accounting []record
	for _, r := range group {
		obs := perJob[r.key()]
		matching := matchingRows(r, queueRows)
		if b.archiveProbe && conflictingIdentity(r, queueRows) {
			obs.err = errIdentity
		}
		if strings.EqualFold(cluster, "all") {
			for _, row := range matching {
				if row.cluster == "" {
					obs.err = errIdentity
				}
			}
		}
		obs.queue = append(obs.queue, matching...)
		if len(matching) == 1 && activeStatus(matching[0].state) != "" &&
			(r.NativeID != "" || (len(r.SubmissionClusters) <= 1 && !strings.EqualFold(cluster, "all"))) {
			continue
		}
		accounting = append(accounting, r)
	}
	// An unresolved submission requires a user/time-range query. That response
	// can also supply other jobs in the group, including those with receipts.
	for _, r := range accounting {
		if r.NativeID == "" {
			b.queryAccountingGroup(ctx, cluster, accounting, nil, perJob)
			return
		}
	}
	const chunkSize = 128
	for start := 0; start < len(accounting); start += chunkSize {
		chunk := accounting[start:min(start+chunkSize, len(accounting))]
		ids := make([]string, 0, len(chunk))
		for _, r := range chunk {
			ids = append(ids, r.NativeID)
		}
		sort.Strings(ids)
		b.queryAccountingGroup(ctx, cluster, chunk, ids, perJob)
	}
}

func (b *Backend) queryAccountingGroup(ctx context.Context, cluster string, group []record, ids []string, perJob map[jobKey]*observations) {
	from := group[0].SubmittedAt
	for _, r := range group[1:] {
		if r.SubmittedAt.Before(from) {
			from = r.SubmittedAt
		}
	}
	rows, err := b.accounting(ctx, cluster, from, ids)
	for _, r := range group {
		obs := perJob[r.key()]
		if err != nil {
			obs.err = err
		} else {
			if b.archiveProbe && conflictingIdentity(r, rows) {
				obs.err = errIdentity
			}
			obs.accounting = append(obs.accounting, matchingRows(r, rows)...)
		}
	}
}

func matchingRows(r record, rows []schedulerRow) []schedulerRow {
	var matched []schedulerRow
	for _, row := range rows {
		if matches(r, row) {
			matched = append(matched, row)
		}
	}
	return matched
}

func (b *Backend) applyObservation(ctx context.Context, r record, observedAt time.Time, obs *observations) (string, error) {
	// Each source must identify at most one allocation for this submission.
	if len(obs.queue) > 1 || len(obs.accounting) > 1 {
		return "", errIdentity
	}
	var row schedulerRow
	if len(obs.queue) == 1 {
		row = obs.queue[0]
	}
	status, exit := activeStatus(row.state), (*int)(nil)
	if len(obs.accounting) == 1 {
		account := obs.accounting[0]
		if row.id != "" && (row.id != account.id ||
			(row.cluster != "" && account.cluster != "" && row.cluster != account.cluster)) {
			return "", errIdentity
		}
		if status == "" {
			row = account
			status, exit = accountingStatus(row)
		} else if row.cluster == "" {
			row.cluster = account.cluster
		}
	}
	if row.id == "" || (status == "" && r.NativeID != "") {
		return "", errUnconfirmed
	}

	current, err := b.update(ctx, r.key(), func(current *record) error {
		if current.Rejected || !matches(*current, row) {
			return errIdentity
		}
		if jobs.Terminal(current.Status) || current.ObservedAt.After(observedAt) {
			return nil
		}
		if current.NativeID == "" {
			current.NativeID = row.id
			current.Cluster = row.cluster
		}
		if status != "" {
			current.ObservedAt = observedAt
			current.Status = status
			current.ExitCode = exit
			if status != jobs.Queued && row.started != nil {
				current.StartedAt = row.started
			}
			if jobs.Terminal(status) {
				current.FinishedAt = row.finished
			}
		}
		return nil
	})
	if err == nil && status == "" {
		err = errUnconfirmed
	}
	return current.Status, err
}
