//go:build !linux

package local

import (
	"os/exec"

	"farexec/internal/rpc"
)

func prepareProcess(*exec.Cmd) error {
	return rpc.PublicError("local sandbox execution requires Linux")
}

func killProcessGroup(*exec.Cmd) {}

func waitForExit(*exec.Cmd) bool { return false }

func processExited(*exec.Cmd) bool { return false }
