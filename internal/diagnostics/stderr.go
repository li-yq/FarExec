// Package diagnostics bounds process output retained for operator logs.
package diagnostics

import (
	"strings"
	"sync"
)

const maxStderrBytes = 4 << 10

// Stderr collects the last few KiB from a child process. Take consumes the
// snapshot so a later failure does not report the same messages again.
type Stderr struct {
	mu        sync.Mutex
	data      []byte
	truncated bool
}

func (s *Stderr) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	size := len(p)
	if size >= maxStderrBytes {
		s.truncated = s.truncated || len(s.data)+size > maxStderrBytes
		s.data = append(s.data[:0], p[size-maxStderrBytes:]...)
	} else {
		if over := len(s.data) + size - maxStderrBytes; over > 0 {
			copy(s.data, s.data[over:])
			s.data = s.data[:len(s.data)-over]
			s.truncated = true
		}
		s.data = append(s.data, p...)
	}
	return size, nil
}

func (s *Stderr) Take() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	text := strings.TrimSpace(string(s.data))
	if s.truncated {
		text = "[earlier stderr omitted] " + text
	}
	s.data = s.data[:0]
	s.truncated = false
	return text
}
