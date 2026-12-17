package local

import (
	"os/exec"
	"syscall"

	"golang.org/x/sys/unix"
)

func prepareProcess(cmd *exec.Cmd) error {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	cmd.SysProcAttr.Pgid = 0
	return nil
}

func killProcessGroup(cmd *exec.Cmd) {
	if err := unix.Kill(-cmd.Process.Pid, unix.SIGKILL); err != nil {
		_ = cmd.Process.Kill()
	}
}

func waitForExit(cmd *exec.Cmd) bool {
	return processWaitable(cmd, 0)
}

func processExited(cmd *exec.Cmd) bool {
	return processWaitable(cmd, unix.WNOHANG)
}

func processWaitable(cmd *exec.Cmd, flags int) bool {
	var info unix.Siginfo
	for {
		err := unix.Waitid(unix.P_PID, cmd.Process.Pid, &info, unix.WEXITED|unix.WNOWAIT|flags, nil)
		if err != unix.EINTR {
			return err == nil && info.Signo != 0
		}
	}
}
