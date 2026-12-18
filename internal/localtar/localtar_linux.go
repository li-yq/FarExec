// Package localtar prepares isolated GNU tar endpoints for local transfers.
package localtar

import (
	"errors"
	"os"
	"os/exec"
	"path"
	"slices"
	"strconv"
)

// Command prepares a local transfer endpoint. The caller owns ExtraFiles and
// must close them after starting the command, including on failure, or when
// discarding the command.
//
// Allowed roots are administrator-controlled directories. Local writers must
// keep the tree stable while it is checked and transferred. Recursive binds
// also require the host mount topology to remain stable.
func Command(roots []string, base string, files []string, push, overwrite bool) (*exec.Cmd, error) {
	root, relative, err := allowedBase(roots, base)
	if err != nil {
		return nil, err
	}
	var members []string
	if !push {
		members, err = memberPaths(files)
		if err != nil {
			return nil, err
		}
	}
	bwrap := systemExecutable("bwrap")
	if bwrap == "" {
		return nil, errors.New("local transfer requires system bubblewrap")
	}
	runtimeArgs, err := tarRuntime()
	if err != nil {
		return nil, err
	}

	var extraFiles []*os.File
	ready := false
	defer func() {
		if !ready {
			for _, file := range extraFiles {
				file.Close()
			}
		}
	}()
	args := []string{
		"--unshare-all", "--unshare-user", "--disable-userns", "--cap-drop", "ALL",
		"--new-session", "--die-with-parent", "--clearenv",
	}
	args = append(args, runtimeArgs...)
	addFD := func(file *os.File) string {
		extraFiles = append(extraFiles, file)
		return strconv.Itoa(2 + len(extraFiles))
	}
	if push {
		filter, err := extractionFilter()
		if err != nil {
			return nil, err
		}
		args = append(args, "--seccomp", addFD(filter))
	}
	dir, err := openBase(root, relative, push)
	if err != nil {
		return nil, err
	}

	workdir := "/data"
	tarArgs := []string{"--restrict", "--file=-", "--numeric-owner"}
	if push {
		args = append(args, "--bind-fd", addFD(dir), "/data")
		if err := checkTree(dir, false); err != nil {
			return nil, err
		}
		tarArgs = append(tarArgs, "--extract", "--no-same-owner", "--no-same-permissions",
			"--no-acls", "--no-xattrs", "--no-selinux", "--touch")
		if overwrite {
			tarArgs = append(tarArgs, "--no-overwrite-dir")
		} else {
			tarArgs = append(tarArgs, "--keep-old-files")
		}
	} else {
		tarArgs = append(tarArgs, "--create", "--one-file-system", "--atime-preserve=system", "--")
		wholeBase := slices.Contains(members, ".")
		if wholeBase {
			args = append(args, "--ro-bind-fd", addFD(dir), "/data")
			if err := checkTree(dir, true); err != nil {
				return nil, err
			}
			tarArgs = append(tarArgs, ".")
		} else {
			// Do not expose unselected entries in base when only named members are pulled.
			defer dir.Close()
			// Assemble the operands with private parent directories. A later
			// replacement of a source path prefix cannot redirect tar through
			// a symlink in the host tree.
			workdir = "/selection"
			args = append(args, "--dir", workdir)
		}
		selected := make(map[string]bool, len(members))
		for _, member := range members {
			if member == "." {
				continue
			}
			file, err := openRelative(dir, member, 0)
			if err != nil {
				return nil, errors.New("cannot open local transfer source member without following links or mounts")
			}
			parent := path.Dir(member)
			for parent != "." && !selected[parent] {
				parent = path.Dir(parent)
			}
			if wholeBase || parent != "." {
				file.Close() // Already included by a recursively checked operand.
				continue
			}
			fd := addFD(file)
			if err := checkTree(file, true); err != nil {
				return nil, err
			}
			selected[member] = true
			args = append(args, "--ro-bind-fd", fd, workdir+"/"+member)
			tarArgs = append(tarArgs, member)
		}
	}
	args = append(args, "--remount-ro", "/", "--chdir", workdir, "--", "/runtime/tar")
	cmd := exec.Command(bwrap, append(args, tarArgs...)...)
	cmd.Env = []string{}
	cmd.Dir = "/"
	cmd.ExtraFiles = extraFiles
	ready = true
	return cmd, nil
}
