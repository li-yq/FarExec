package local

import (
	"strings"
	"testing"
	"unicode/utf8"

	"farexec/internal/jobs"
)

func TestLogRingUTF8AndPageBoundary(t *testing.T) {
	var log logRing
	prefix := strings.Repeat("x", logPageSize-1)
	log.write([]byte(prefix))
	runeBytes := []byte("世")
	log.write(runeBytes[:1])
	if log.end != uint64(len(prefix)) {
		t.Fatal("incomplete rune advanced the cursor")
	}
	log.write(runeBytes[1:])
	log.write([]byte{0xff, 'a', 0xf0, 0x9f})
	log.finish()
	if !log.validCursor(log.end) || log.validCursor(log.end+1) || log.validCursor(uint64(len(prefix)+1)) {
		t.Fatal("log accepted a future cursor or one in the middle of a rune")
	}
	first, next, truncated := log.read(0)
	if first != prefix || next != uint64(len(prefix)) || truncated {
		t.Fatalf("first page length = %d, next = %d, truncated = %t", len(first), next, truncated)
	}
	last, end, truncated := log.read(next)
	if last != "世�a�" || end != log.end || truncated {
		t.Fatalf("last page = %q, next = %d, truncated = %t", last, end, truncated)
	}
}

func TestLogRingWrapAndStaleCursor(t *testing.T) {
	var log logRing
	text := strings.Repeat("雪", logCapacity) + "tail!"
	log.write([]byte(text))
	if len(log.data) != logCapacity || log.end != uint64(len(text)) {
		t.Fatalf("ring holds %d bytes at offset %d", len(log.data), log.end)
	}
	start := len(text) - logCapacity
	if utf8.RuneStart(text[start]) {
		t.Fatal("test log must overwrite part of a rune")
	}
	for !utf8.RuneStart(text[start]) {
		start++
	}
	var output strings.Builder
	var cursor uint64
	for cursor < log.end {
		page, next, truncated := log.read(cursor)
		if next <= cursor || !log.validCursor(next) || len(page) > logPageSize || !utf8.ValidString(page) || truncated != (cursor == 0) {
			t.Fatalf("read at %d: len = %d, next = %d, truncated = %t", cursor, len(page), next, truncated)
		}
		output.WriteString(page)
		cursor = next
	}
	if output.String() != text[start:] {
		t.Fatal("ring pages did not reproduce the intact retained suffix")
	}
}

func TestLocalSnapshotLogEOFAfterAllPages(t *testing.T) {
	j := job{status: jobs.Exited, instance: "run", id: "j-test", outputEOF: true}
	j.logs.write([]byte(strings.Repeat("x", logPageSize+1)))
	first, err := j.poll(t.Context(), 0, 0, true)
	if err != nil || first.Status != jobs.Exited || first.OutputEOF || len(first.Output) != logPageSize {
		t.Fatalf("first poll: %+v (%v)", first, err)
	}
	last, err := j.poll(t.Context(), logPageSize, 0, true)
	if err != nil || !last.OutputEOF || last.Output != "x" {
		t.Fatalf("last poll: %+v (%v)", last, err)
	}
	j.outputEOF = false
	open, err := j.poll(t.Context(), logPageSize+1, 0, true)
	if err != nil || open.OutputEOF || open.Output != "" {
		t.Fatalf("poll before pipe closure: %+v (%v)", open, err)
	}
}
