package localtar

import (
	"debug/elf"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

func systemExecutable(name string) string {
	for _, dir := range []string{"/usr/bin", "/bin"} {
		p := filepath.Join(dir, name)
		info, err := os.Stat(p)
		if err == nil && info.Mode().IsRegular() && unix.Access(p, unix.X_OK) == nil {
			return p
		}
	}
	return ""
}

// Mount only the system tar binary, its ELF interpreter and the libraries it
// needs. Lookup uses system paths to keep the runtime independent of PATH,
// LD_LIBRARY_PATH, the gateway's home directory and host loader configuration.
func tarRuntime() ([]string, error) {
	tar := systemExecutable("tar")
	if tar == "" {
		return nil, errors.New("local transfer requires system GNU tar")
	}
	unavailable := errors.New("cannot prepare the local transfer GNU tar runtime")
	exe, err := elf.Open(tar)
	if err != nil {
		return nil, unavailable
	}
	defer exe.Close()
	args := []string{"--ro-bind", tar, "/runtime/tar"}
	var interp string
	for _, prog := range exe.Progs {
		if prog.Type != elf.PT_INTERP {
			continue
		}
		if prog.Filesz < 2 || prog.Filesz > 4096 {
			return nil, unavailable
		}
		value, err := io.ReadAll(prog.Open())
		if err != nil || len(value) < 2 || value[len(value)-1] != 0 {
			return nil, unavailable
		}
		interp = string(value[:len(value)-1])
	}
	libs, err := exe.ImportedLibraries()
	if err != nil {
		return nil, unavailable
	}
	if interp == "" && len(libs) == 0 {
		return args, nil // Static system tar.
	}
	if filepath.Clean(interp) != interp || !strings.HasPrefix(interp, "/lib") {
		return nil, unavailable
	}
	loader, err := filepath.EvalSymlinks(interp)
	if err != nil {
		return nil, unavailable
	}
	args = append(args, "--ro-bind", interp, interp, "--setenv", "LD_LIBRARY_PATH", "/runtime/lib")
	dirs := []string{filepath.Dir(loader), filepath.Dir(interp), "/lib64", "/usr/lib64", "/lib", "/usr/lib"}
	mounted := map[string]bool{filepath.Base(interp): true}
	for len(libs) > 0 {
		name := libs[0]
		libs = libs[1:]
		if mounted[name] {
			continue
		}
		if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') {
			return nil, unavailable
		}
		p, deps, err := systemLibrary(dirs, name, exe)
		if err != nil {
			return nil, unavailable
		}
		args = append(args, "--ro-bind", p, "/runtime/lib/"+name)
		libs = append(libs, deps...)
		mounted[name] = true
	}
	return args, nil
}

func systemLibrary(dirs []string, name string, exe *elf.File) (string, []string, error) {
	for _, dir := range dirs {
		p := filepath.Join(dir, name)
		lib, err := elf.Open(p)
		if err != nil {
			continue
		}
		matches := lib.Class == exe.Class && lib.Machine == exe.Machine && lib.Data == exe.Data
		deps, err := lib.ImportedLibraries()
		lib.Close()
		if matches && err == nil {
			return p, deps, nil
		}
	}
	return "", nil, os.ErrNotExist
}
