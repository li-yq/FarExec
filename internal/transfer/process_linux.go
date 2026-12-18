package transfer

import (
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

func prepareProcess(cmd *exec.Cmd) error {
	var attr syscall.SysProcAttr
	if cmd.SysProcAttr != nil {
		attr = *cmd.SysProcAttr
	}
	attr.Setpgid, attr.Pgid = true, 0
	cmd.SysProcAttr = &attr
	return nil
}

func observeExit(cmd *exec.Cmd) error {
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, cmd.Process.Pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
		if err != unix.EINTR {
			return err
		}
	}
}

// Only call while the leader is unreaped and still owns its process group ID.
func stopProcessGroup(cmd *exec.Cmd) error {
	err := unix.Kill(-cmd.Process.Pid, unix.SIGKILL)
	if err == nil || err == unix.ESRCH {
		return nil
	}
	_ = cmd.Process.Kill()
	return err
}
