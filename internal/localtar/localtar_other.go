//go:build !linux

package localtar

import (
	"errors"
	"os/exec"
)

func Command(roots []string, base string, files []string, push, overwrite bool) (*exec.Cmd, error) {
	return nil, errors.New("local transfer requires Linux")
}
