package local

import (
	"slices"
	"time"
)

const (
	maxCompletedJobs   = 4096
	completedLogBudget = 16 << 20
	completedLogTTL    = 30 * time.Minute
	deliveredLogTTL    = time.Minute
)

// complete runs after Wait, lock release and output drain, including silent jobs.
func (m *Backend) complete(j *job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j.mu.Lock()
	j.cmd, j.output, j.release = nil, nil, nil
	j.finished, j.changed = nil, nil
	if len(j.logs.data) > 0 {
		m.completedLogBytes += cap(j.logs.data)
		m.completedLogs = append(m.completedLogs, j)
	}
	j.mu.Unlock()
	if m.jobs[j.id] == j {
		m.completed = append(m.completed, j)
		if len(m.completed) > maxCompletedJobs {
			oldest := m.completed[0]
			m.completed[0] = nil
			m.completed = m.completed[1:]
			delete(m.jobs, oldest.id)
			m.order = slices.DeleteFunc(m.order, func(item *job) bool { return item == oldest })
			m.completedLogs = slices.DeleteFunc(m.completedLogs, func(item *job) bool { return item == oldest })
			oldest.mu.Lock()
			m.dropLog(oldest)
			oldest.mu.Unlock()
		}
	}
	if m.closed || m.completedLogBytes > completedLogBudget {
		m.pruneLogs(time.Now(), completedLogBudget)
	}
}

func (m *Backend) dropLog(j *job) {
	m.completedLogBytes -= cap(j.logs.data)
	j.logs.data = nil
	j.logs.pending = nil
	j.outputExpired = j.logs.end != 0
}

func (m *Backend) reapLogs() {
	defer close(m.logCleanupDone)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopLogCleanup:
			m.mu.Lock()
			m.pruneLogs(time.Now(), 0)
			m.mu.Unlock()
			return
		case now := <-ticker.C:
			m.mu.Lock()
			m.pruneLogs(now, completedLogBudget)
			m.mu.Unlock()
		}
	}
}

// Called under m.mu. Evict delivered output before unread output, FIFO
// within each class. The periodic pass also removes expired pages.
func (m *Backend) pruneLogs(now time.Time, budget int) {
	m.completedLogs = slices.DeleteFunc(m.completedLogs, func(j *job) bool {
		j.mu.Lock()
		defer j.mu.Unlock()
		delivered := !j.finalPageAt.IsZero()
		expired := !now.Before(j.finishedAt.Add(completedLogTTL)) ||
			(delivered && !now.Before(j.finalPageAt.Add(deliveredLogTTL)))
		if !m.closed && !expired && !(delivered && m.completedLogBytes > budget) {
			return false
		}
		m.dropLog(j)
		return true
	})
	for m.completedLogBytes > budget {
		j := m.completedLogs[0]
		m.completedLogs[0] = nil
		m.completedLogs = m.completedLogs[1:]
		j.mu.Lock()
		m.dropLog(j)
		j.mu.Unlock()
	}
}
