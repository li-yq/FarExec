package local

import (
	"slices"
	"time"
)

const (
	completedLogBudget = 16 << 20
	completedLogTTL    = 30 * time.Minute
	deliveredLogTTL    = time.Minute
)

func (m *Backend) keepCompletedLog(j *job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j.mu.Lock()
	if len(j.logs.data) == 0 {
		j.mu.Unlock()
		return
	}
	m.completedLogBytes += cap(j.logs.data)
	m.completedLogs = append(m.completedLogs, j)
	j.mu.Unlock()
	m.pruneLogs(time.Now(), completedLogBudget)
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

// pruneLogs runs under m.mu. It expires delivered logs sooner, and frees older
// completed logs first when memory is needed. Running jobs keep their rings.
func (m *Backend) pruneLogs(now time.Time, budget int) {
	m.completedLogs = slices.DeleteFunc(m.completedLogs, func(j *job) bool {
		j.mu.Lock()
		defer j.mu.Unlock()
		expired := !now.Before(j.finishedAt.Add(completedLogTTL)) ||
			(!j.finalPageAt.IsZero() && !now.Before(j.finalPageAt.Add(deliveredLogTTL)))
		if !m.closed && !expired && m.completedLogBytes <= budget {
			return false
		}
		m.completedLogBytes -= cap(j.logs.data)
		j.logs.data = nil
		j.logs.pending = nil
		j.outputExpired = true
		return true
	})
}
