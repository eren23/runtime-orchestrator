package runnerprocess

import (
	"os"
	"strings"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"golang.org/x/sys/unix"
)

// materializeWorkspace runs before the child exists. The sandbox profile makes
// /work a16MiB tmpfs mount whose parent is immutable. All input ancestors belong
// to root; the child writes only output. Cleanup never follows a symlink.
func materializeWorkspace(dir string, bundle inputbundle.InputBundle, gid uint32) error {
	if bundle.Validate() != nil {
		return core.ErrInvalid
	}
	fd, err := unix.Open(dir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var info unix.Stat_t
	if unix.Fstat(fd, &info) != nil || info.Uid != 0 || os.Geteuid() != 0 {
		return core.ErrDenied
	}
	if err = unix.Fchmod(fd, 0755); err != nil {
		return err
	}
	if err = clearDirectory(fd); err != nil {
		return err
	}
	if err = unix.Mkdirat(fd, "inputs", 0755); err != nil {
		return err
	}
	if err = unix.Mkdirat(fd, "output", 0770); err != nil {
		return err
	}
	out, err := unix.Openat(fd, "output", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	err = unix.Fchown(out, 0, int(gid))
	if err == nil {
		err = unix.Fchmod(out, 0770)
	}
	unix.Close(out)
	if err != nil {
		return err
	}
	inputs, err := unix.Openat(fd, "inputs", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(inputs)
	for _, file := range bundle.Files {
		if err = writeInputAt(inputs, file.Path, file.Content); err != nil {
			return err
		}
	}
	return unix.Fchmod(inputs, 0555)
}

func writeInputAt(root int, path string, content []byte) error {
	parts := strings.Split(path, "/")
	fd, err := unix.Dup(root)
	if err != nil {
		return err
	}
	for _, part := range parts[:len(parts)-1] {
		err = unix.Mkdirat(fd, part, 0755)
		if err != nil && err != unix.EEXIST {
			unix.Close(fd)
			return err
		}
		next, e := unix.Openat(fd, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		unix.Close(fd)
		if e != nil {
			return e
		}
		fd = next
		if e = unix.Fchmod(fd, 0755); e != nil {
			unix.Close(fd)
			return e
		}
	}
	defer unix.Close(fd)
	file, err := unix.Openat(fd, parts[len(parts)-1], unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0444)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(file), path)
	_, err = f.Write(content)
	if err == nil {
		err = f.Chmod(0444)
	}
	if err == nil {
		err = f.Sync()
	}
	ce := f.Close()
	if err == nil {
		err = ce
	}
	return err
}

// clearDirectory never touches a link target. The child cannot replace a name in fd
// after Fstatat finds a directory: fd is root-owned with mode 0755 or 0700, or it is
// /dev/shm and no other process is left (EndLeftovers).
// Fchmodat thus needs no AT_SYMLINK_NOFOLLOW. That flag needs fchmodat2, which the
// pinned gVisor does not have. The runner has no DAC_OVERRIDE, so it sets the mode
// before the open.
func clearDirectory(fd int) error {
	copyFD, err := unix.Dup(fd)
	if err != nil {
		return err
	}
	directory := os.NewFile(uintptr(copyFD), "workspace")
	names, err := directory.Readdirnames(-1)
	directory.Close()
	if err != nil {
		return err
	}
	for _, name := range names {
		var info unix.Stat_t
		if err = unix.Fstatat(fd, name, &info, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return err
		}
		if info.Mode&unix.S_IFMT == unix.S_IFDIR {
			if err = unix.Fchownat(fd, name, 0, 0, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return err
			}
			if err = unix.Fchmodat(fd, name, 0700, 0); err != nil {
				return err
			}
			child, e := unix.Openat(fd, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
			if e != nil {
				return e
			}
			err = clearDirectory(child)
			unix.Close(child)
			if err != nil {
				return err
			}
			if err = unix.Unlinkat(fd, name, unix.AT_REMOVEDIR); err != nil {
				return err
			}
		} else if err = unix.Unlinkat(fd, name, 0); err != nil {
			return err
		}
	}
	return nil
}
