package transport

import (
	"errors"
	"fmt"
	"os/exec"
	"strings"
)

// Command appends args to a trusted command prefix. The posix mode quotes each
// appended argument for one POSIX shell parse, as used by SSH remote commands.
func Command(prefix []string, escape string, args ...string) (*exec.Cmd, error) {
	if len(prefix) == 0 || prefix[0] == "" {
		return nil, errors.New("command prefix requires an executable")
	}
	if escape != "none" && escape != "posix" {
		return nil, fmt.Errorf("invalid command escape mode %q", escape)
	}
	for i, arg := range prefix {
		if strings.ContainsRune(arg, 0) {
			return nil, fmt.Errorf("command prefix argument %d contains NUL", i)
		}
	}

	argv := make([]string, 0, len(prefix)-1+len(args))
	argv = append(argv, prefix[1:]...)
	for i, arg := range args {
		if strings.ContainsRune(arg, 0) {
			return nil, fmt.Errorf("command argument %d contains NUL", i)
		}
		if escape == "posix" {
			arg = "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
		}
		argv = append(argv, arg)
	}
	return exec.Command(prefix[0], argv...), nil
}
