package runnerprocess

import (
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"golang.org/x/sys/unix"
	"os"
	"syscall"
	"time"
)

// EndLeftovers ends each process that a step left in the container and empties /dev/shm. A warm runner
// calls it before it binds the next step of the agent, with no program that runs. The runner must be PID 1 of its
// container (shareProcessNamespace is false): kill(-1) then reaches each other process of the container and not the
// runner. Each orphan becomes a child of PID 1, so the call returns only after the runner reaped each of them.
// ponytail: SysV IPC objects and POSIX message queues of a step stay. Remove them here if a program uses them.
func EndLeftovers() error {
	if os.Getpid() != 1 {
		return core.ErrDenied
	}
	if e := syscall.Kill(-1, syscall.SIGKILL); e != nil && !errors.Is(e, syscall.ESRCH) {
		return e
	}
	wait4 := func() (int, error) { return syscall.Wait4(-1, nil, syscall.WNOHANG, nil) }
	if e := reap(wait4, time.Now); e != nil {
		return e
	}
	fd, e := unix.Open("/dev/shm", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if errors.Is(e, os.ErrNotExist) {
		return nil
	}
	if e != nil {
		return e
	}
	defer unix.Close(fd)
	return clearDirectory(fd)
}

// reap waits for each child of the runner until no child is left (ECHILD). It takes wait4 and the clock as arguments, so
// a test can drive it without PID 1.
func reap(wait4 func() (int, error), now func() time.Time) error {
	for deadline := now().Add(5 * time.Second); ; {
		pid, e := wait4()
		if errors.Is(e, syscall.ECHILD) {
			return nil
		}
		if e != nil && !errors.Is(e, syscall.EINTR) {
			return e
		}
		// Check the deadline on each pass. A survivor that forks short-lived children makes wait4 return a pid on each
		// pass, and the loop must not wait for it until the pod deadline.
		if now().After(deadline) {
			return errors.New("a leftover process did not end")
		}
		if pid == 0 {
			time.Sleep(10 * time.Millisecond)
		}
	}
}
