package slurm

import (
	"errors"
	"io"
	"strconv"
	"unicode/utf8"

	"farexec/internal/jobs"
	"farexec/internal/rpc"
	"golang.org/x/sys/unix"
)

const logPageSize = 64 << 10

func parseOffset(cursor string) (int64, error) {
	if cursor == "" {
		return 0, nil
	}
	offset, err := strconv.ParseInt(cursor, 10, 64)
	if err != nil || offset < 0 || strconv.FormatInt(offset, 10) != cursor {
		return 0, rpc.PublicError("invalid log cursor")
	}
	return offset, nil
}

func (b *Backend) readLog(key jobKey, offset int64, snapshot *jobs.Snapshot) {
	snapshot.NextCursor = strconv.FormatInt(offset, 10)
	data, end, more, eof, err := b.logPage(key, offset, jobs.Terminal(snapshot.Status))
	if err != nil {
		if snapshot.PollError != "" {
			snapshot.PollError += ". "
		}
		snapshot.PollError += err.Error()
		return
	}
	snapshot.Output = data
	snapshot.NextCursor = strconv.FormatInt(end, 10)
	snapshot.Truncated = more
	snapshot.OutputEOF = eof
}

func (b *Backend) logPage(key jobKey, offset int64, terminal bool) (string, int64, bool, bool, error) {
	errLog := errors.New("cannot read Slurm job output")
	dir, err := b.jobDir(key)
	if err != nil {
		return "", offset, false, false, errLog
	}
	defer dir.Close()
	file, err := openFile(dir, logName, unix.O_RDONLY)
	if err != nil {
		return "", offset, false, false, errLog
	}
	defer file.Close()
	before, err := file.Stat()
	if err != nil {
		return "", offset, false, false, errLog
	}
	if offset > before.Size() {
		return "", offset, false, false, errors.New("Slurm log cursor exceeds available output")
	}
	want := min(int64(logPageSize+utf8.UTFMax), before.Size()-offset)
	buf := make([]byte, want)
	if _, err := file.ReadAt(buf, offset); err != nil && !(want == 0 && errors.Is(err, io.EOF)) {
		return "", offset, false, false, errLog
	}
	after, err := file.Stat()
	if err != nil || after.Size() < before.Size() {
		return "", offset, false, false, errLog
	}
	// Keep the cursor in raw file bytes and defer an unfinished UTF-8 rune
	// at a live file's tail. Invalid bytes are delivered as replacement runes.
	out := make([]byte, 0, min(logPageSize, len(buf)))
	n := 0
	for n < len(buf) && n < logPageSize {
		if !utf8.FullRune(buf[n:]) && (!terminal || after.Size() > before.Size()) {
			break
		}
		r, size := utf8.DecodeRune(buf[n:])
		if n+size > logPageSize {
			break
		}
		out = utf8.AppendRune(out, r)
		n += size
	}
	end := offset + int64(n)
	return string(out), end, end < after.Size() && n > 0, terminal && end == after.Size(), nil
}
