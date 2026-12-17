package local

import (
	"unicode/utf8"

	"farexec/internal/rpc"
)

const (
	logCapacity  = 256 << 10
	logPageSize  = 64 << 10
	errLogCursor = rpc.PublicError("invalid log cursor")
)

// logRing stores UTF-8 and uses absolute byte offsets in that stream. Its base
// may land inside an overwritten rune, in which case reads start at the next
// intact rune. The pending bytes hold an incomplete rune between pipe reads.
type logRing struct {
	data    []byte
	end     uint64
	pending []byte
}

func (l *logRing) append(p []byte) {
	if l.end < logCapacity {
		n := min(logCapacity-int(l.end), len(p))
		l.data = append(l.data, p[:n]...)
		l.end += uint64(n)
		p = p[n:]
	}
	if len(p) == 0 {
		return
	}
	if excess := len(p) - logCapacity; excess > 0 {
		l.end += uint64(excess)
		p = p[excess:]
	}
	start := int(l.end % logCapacity)
	n := copy(l.data[start:], p)
	copy(l.data, p[n:])
	l.end += uint64(len(p))
}

func (l *logRing) write(p []byte) {
	if len(l.pending) > 0 {
		p = append(l.pending, p...)
		l.pending = nil
	}
	if utf8.Valid(p) {
		l.append(p)
		return
	}
	normalized := make([]byte, 0, len(p))
	for len(p) > 0 {
		if !utf8.FullRune(p) {
			l.pending = append(l.pending, p...)
			break
		}
		r, n := utf8.DecodeRune(p)
		normalized = utf8.AppendRune(normalized, r)
		p = p[n:]
	}
	l.append(normalized)
}

func (l *logRing) finish() {
	if len(l.pending) != 0 {
		l.append([]byte(string(utf8.RuneError)))
		l.pending = nil
	}
}

func (l *logRing) first() uint64 {
	start := l.end - uint64(len(l.data))
	for start < l.end && !utf8.RuneStart(l.data[start%logCapacity]) {
		start++
	}
	return start
}

func (l *logRing) validCursor(cursor uint64) bool {
	return cursor <= l.end &&
		(cursor <= l.first() || cursor == l.end || utf8.RuneStart(l.data[cursor%logCapacity]))
}

func (l *logRing) read(cursor uint64) (output string, end uint64, truncated bool) {
	start := max(cursor, l.first())
	end = min(start+logPageSize, l.end)
	for end < l.end && !utf8.RuneStart(l.data[end%logCapacity]) {
		end--
	}
	buf := make([]byte, int(end-start))
	if len(buf) > 0 {
		i := int(start % logCapacity)
		n := copy(buf, l.data[i:])
		copy(buf[n:], l.data)
	}
	return string(buf), end, start != cursor
}
