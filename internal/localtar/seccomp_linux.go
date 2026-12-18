package localtar

import (
	"encoding/binary"
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// GNU tar handles paths and conflicts. Enforce the local endpoint's entry
// types at the syscall boundary and require open/openat writes to create a
// fresh inode. GNU tar on glibc 2.43+ uses openat2 in subdirectories without
// falling back on EPERM/ENOSYS, so openat2 is allowed while link and special-file
// syscalls remain blocked.
func extractionFilter() (*os.File, error) {
	deny := []uint32{unix.SYS_LINKAT, unix.SYS_SYMLINKAT, unix.SYS_MKNODAT,
		unix.SYS_TRUNCATE, unix.SYS_IO_URING_SETUP}
	const noLegacyOpen = ^uint32(0)
	legacyOpen := noLegacyOpen
	var arch uint32
	switch runtime.GOARCH {
	case "amd64":
		arch = unix.AUDIT_ARCH_X86_64
		// Legacy x86-64 syscall numbers are absent from asm-generic Go ports.
		legacyOpen = 2
		deny = append(deny, 85, 86, 88, 133) // creat, link, symlink, mknod
	case "arm64":
		arch = unix.AUDIT_ARCH_AARCH64
	case "riscv64":
		arch = unix.AUDIT_ARCH_RISCV64
	default:
		return nil, errors.New("local transfer extraction is unavailable on this Linux architecture")
	}
	const (
		load  = unix.BPF_LD | unix.BPF_W | unix.BPF_ABS
		equal = unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K
		ret   = unix.BPF_RET | unix.BPF_K
	)
	filter := []unix.SockFilter{
		{Code: load, K: 4}, // seccomp_data.arch
		{Code: equal, K: arch, Jt: 1},
		{Code: ret, K: unix.SECCOMP_RET_KILL_PROCESS},
		{Code: load, K: 0}, // seccomp_data.nr
		{Code: unix.BPF_JMP | unix.BPF_JGE | unix.BPF_K, K: 0x40000000, Jf: 1}, // Reject x32 and other tagged syscalls.
		{Code: ret, K: unix.SECCOMP_RET_KILL_PROCESS},
	}
	const reject = unix.SECCOMP_RET_ERRNO | uint32(unix.EPERM)
	for _, number := range deny {
		filter = append(filter, unix.SockFilter{Code: equal, K: number, Jf: 1}, unix.SockFilter{Code: ret, K: reject})
	}
	checkOpen := func(number, flagsOffset uint32) {
		const (
			and  = unix.BPF_ALU | unix.BPF_AND | unix.BPF_K
			jset = unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K
		)
		filter = append(filter,
			unix.SockFilter{Code: equal, K: number, Jf: 6},
			unix.SockFilter{Code: load, K: flagsOffset},
			unix.SockFilter{Code: jset, K: unix.O_ACCMODE | unix.O_TRUNC, Jf: 3},
			unix.SockFilter{Code: and, K: unix.O_CREAT | unix.O_EXCL},
			unix.SockFilter{Code: equal, K: unix.O_CREAT | unix.O_EXCL, Jt: 1},
			unix.SockFilter{Code: ret, K: reject},
			unix.SockFilter{Code: ret, K: unix.SECCOMP_RET_ALLOW},
		)
	}
	checkOpen(unix.SYS_OPENAT, 32) // seccomp_data.args[2], low word
	if legacyOpen != noLegacyOpen {
		checkOpen(legacyOpen, 24) // seccomp_data.args[1], low word
	}
	filter = append(filter, unix.SockFilter{Code: ret, K: unix.SECCOMP_RET_ALLOW})

	r, w, err := os.Pipe()
	if err != nil {
		return nil, errors.New("cannot prepare local transfer syscall restrictions")
	}
	writeErr := binary.Write(w, binary.NativeEndian, filter)
	closeErr := w.Close()
	if writeErr != nil || closeErr != nil {
		r.Close()
		return nil, errors.New("cannot prepare local transfer syscall restrictions")
	}
	return r, nil
}
