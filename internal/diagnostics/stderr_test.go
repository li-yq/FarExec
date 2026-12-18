package diagnostics

import (
	"strings"
	"testing"
)

func TestStderrKeepsOnlyRecentDiagnostics(t *testing.T) {
	var stderr Stderr
	much := strings.Repeat("x", 2*maxStderrBytes)
	if n, err := stderr.Write([]byte(much)); n != len(much) || err != nil {
		t.Fatalf("write returned %d, %v", n, err)
	}
	_, _ = stderr.Write([]byte("useful diagnostic\n"))
	text := stderr.Take()
	if !strings.HasPrefix(text, "[earlier stderr omitted] ") || !strings.HasSuffix(text, "useful diagnostic") ||
		len(text) > maxStderrBytes+len("[earlier stderr omitted] ") {
		t.Fatalf("unexpected diagnostic snapshot (%d bytes)", len(text))
	}
	if text := stderr.Take(); text != "" {
		t.Fatal("diagnostics were returned twice")
	}
}
