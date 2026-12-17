package instance

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestBwrapCommand(t *testing.T) {
	if os.Getenv("FAREXEC_TEST_BWRAP") != "1" {
		t.Skip("set FAREXEC_TEST_BWRAP=1 to run bubblewrap")
	}
	s, root, config := testStore(t, "/project/data")
	handle(t, s, "instance.create", `{"name":"sample"}`)
	workspace := filepath.Join(root, "sample", workspaceName)
	if err := os.Mkdir(filepath.Join(workspace, "sub dir"), 0700); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(t.TempDir(), "host-secret")
	if err := os.WriteFile(secret, []byte("host secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secret, filepath.Join(workspace, "outside")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FAREXEC_TEST_SECRET", "host only")
	cmd, release, err := s.Command("sample", "", []string{"/bin/bash", "-ec", `
[[ $PWD == /project/data && $HOME == /tmp && -z ${FAREXEC_TEST_SECRET+x} ]]
[[ ! -e "$1" && ! -e outside && ! -e /proc/self/fd/3 ]]
grep -q ' /usr ro[, ]' /proc/self/mountinfo
read -r line
printf '%s\n' "$line" > 'sub dir/persisted'
printf 'temporary\n' > /tmp/farexec-private
printf '<%s>\n' "$2" "$3" "$4"
printf 'stderr\n' >&2
exit 23
`, "test", secret, "", "hello 'world'", "line\nbreak"})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	cmd.Stdin = strings.NewReader("workspace contents\n")
	out, err := cmd.CombinedOutput()
	release()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 23 || string(out) != "<>\n<hello 'world'>\n<line\nbreak>\nstderr\n" {
		t.Fatalf("unexpected sandbox exit: %q (%v)", out, err)
	}
	if data, err := os.ReadFile(filepath.Join(workspace, "sub dir", "persisted")); err != nil || string(data) != "workspace contents\n" {
		t.Fatalf("persistence: %q (%v)", data, err)
	}
	s, err = Open(config)
	if err != nil {
		t.Fatal(err)
	}
	cmd, release, err = s.Command("sample", "/project/data/sub dir", []string{"/bin/bash", "-ec", `
[[ ! -e /tmp/farexec-private ]]
printf '%s\n' "$PWD"
cat persisted
`})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	out, err = cmd.CombinedOutput()
	if err != nil || string(out) != "/project/data/sub dir\nworkspace contents\n" {
		t.Fatalf("unexpected second sandbox exit: %q (%v)", out, err)
	}
}
