package transport

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

func TestCommandNone(t *testing.T) {
	backing := []string{"./launcher", "trusted 'prefix'", "", "keep"}
	args := []string{"pull", "two words", "", "'\"$*"}
	cmd, err := Command(backing[:3], "none", args...)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"./launcher", "trusted 'prefix'", "", "pull", "two words", "", "'\"$*"}
	if !slices.Equal(cmd.Args, want) {
		t.Fatalf("argv = %q, want %q", cmd.Args, want)
	}
	if backing[3] != "keep" {
		t.Fatalf("prefix backing array changed: %q", backing)
	}
}

func TestCommandPOSIXRoundTrip(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("POSIX shell unavailable")
	}
	// Join argv like SSH does, then let one shell parse the remote command.
	prefix := []string{sh, "-c", `
remote=$1
shift
for arg do
    remote="$remote $arg"
done
exec "$0" -c "$remote"
`, sh, `printf '%s\000'`}
	tests := [][]string{
		{"rpc"},
		{"pull", "--instance", "Prep", "--base", "/my dir", "--", "", "-file", "space\tand\nnewline", "'", "a'b'c", `"\*?[a]`, "文件", "$(printf changed)", "`printf changed`", "x; printf changed"},
		{"push", "--instance", "Run", "--base", "/dir with 'quotes'", "--overwrite"},
	}
	for _, args := range tests {
		t.Run(args[0], func(t *testing.T) {
			trusted := slices.Clone(prefix)
			original := slices.Clone(args)
			cmd, err := Command(prefix, "posix", args...)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(cmd.Args[:len(prefix)], trusted) || !slices.Equal(prefix, trusted) || !slices.Equal(args, original) {
				t.Fatalf("Command changed its input: argv %q, prefix %q, args %q", cmd.Args, prefix, args)
			}
			if got, want := cmd.Args[len(prefix)], "'"+args[0]+"'"; got != want {
				t.Fatalf("subcommand argument = %q, want %q", got, want)
			}
			output, err := cmd.Output()
			if err != nil {
				t.Fatal(err)
			}
			want := strings.Join(args, "\x00") + "\x00"
			if string(output) != want {
				t.Fatalf("shell output = %q, want %q", output, want)
			}
		})
	}
}

func TestCommandValidation(t *testing.T) {
	tests := []struct {
		name   string
		prefix []string
		escape string
		args   []string
	}{
		{name: "no prefix", escape: "none"},
		{name: "empty executable", prefix: []string{""}, escape: "none"},
		{name: "missing escape without args", prefix: []string{"./launcher"}},
		{name: "unknown escape without args", prefix: []string{"./launcher"}, escape: "POSIX"},
		{name: "NUL in executable", prefix: []string{"./launch\x00er"}, escape: "none"},
		{name: "NUL in prefix", prefix: []string{"./launcher", "a\x00b"}, escape: "posix"},
		{name: "NUL with none", prefix: []string{"./launcher"}, escape: "none", args: []string{"a\x00b"}},
		{name: "NUL with posix", prefix: []string{"./launcher"}, escape: "posix", args: []string{"a\x00b"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if cmd, err := Command(tt.prefix, tt.escape, tt.args...); err == nil || cmd != nil {
				t.Fatalf("Command() = %v, %v, want nil command and error", cmd, err)
			}
		})
	}
	for _, escape := range []string{"none", "posix"} {
		prefix := []string{"./launcher", "trusted arg"}
		cmd, err := Command(prefix, escape)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(cmd.Args, prefix) {
			t.Fatalf("argv = %q, want %q", cmd.Args, prefix)
		}
	}
}
