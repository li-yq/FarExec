//go:build !linux

package transfer

import (
	"errors"
	"os/exec"
)

var errPlatform = errors.New("transfer process management requires Linux")

func prepareProcess(*exec.Cmd) error { return errPlatform }

func observeExit(*exec.Cmd) error { return errPlatform }

func stopProcessGroup(*exec.Cmd) error { return errPlatform }
