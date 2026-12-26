//go:build linux

package runnerprocess

import (
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
)

// Intent: as PID 1 of a container, EndLeftovers ends each process that a step left and empties /dev/shm.
// Preconditions: the test binary is PID 1 (a normal go test skips). Faults: as UID 65532, two orphans of a shell, one
// setsid process, a loop that ignores SIGTERM, and one direct child that nobody waits for. Two files in /dev/shm, a
// directory of the child with a link to a directory of the runner, and a directory with mode 0000.
// Witness: /proc, /dev/shm and the file of the runner. Invariant: the call returns only when no other process is left. Deadline: the 5 s of
// the reap loop. Verdict: no process except PID 1, /dev/shm is empty, the file of the runner stays, and a
// second call with nothing left gives nil.
//
// Run it as PID 1 in a container, from the repository root (no --init, so the test binary is PID 1):
//
//	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go test -c -o /tmp/rp.test ./internal/runnerprocess/
//	docker run --rm --network none -v /tmp/rp.test:/rp.test:ro --entrypoint /rp.test alpine:3.21 -test.run TestEndLeftoversEndsEachProcessAsPIDOne -test.v
//
// On a gVisor node, add --runtime=runsc to the docker command.
func TestEndLeftoversEndsEachProcessAsPIDOne(t *testing.T) {
	if os.Getpid() != 1 {
		t.Skip("needs PID 1 of a container")
	}
	program := &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65532, Gid: 65532}}
	state := t.TempDir()
	record := state + "/record"
	if e := os.WriteFile(record, []byte("runner"), 0600); e != nil {
		t.Fatal(e)
	}
	shell := exec.Command("/bin/sh", "-c", `set -e; cd /dev/shm; mkdir open shut; ln -s "$0" open/link; echo a > shut/file; chmod 0 shut; sleep 600 & sleep 600 & setsid sleep 600 & (trap "" TERM; while :; do sleep 1; done) & exit 0`, state)
	shell.SysProcAttr = program
	if e := shell.Run(); e != nil {
		t.Fatal(e)
	}
	direct := exec.Command("/bin/sleep", "600")
	direct.SysProcAttr = program
	if e := direct.Start(); e != nil {
		t.Fatal(e)
	}
	for _, name := range []string{"/dev/shm/a", "/dev/shm/b"} {
		if e := os.WriteFile(name, []byte("left"), 0644); e != nil {
			t.Fatal(e)
		}
	}
	others := func() []int {
		entries, e := os.ReadDir("/proc")
		if e != nil {
			t.Fatal(e)
		}
		var pids []int
		for _, d := range entries {
			if pid, e := strconv.Atoi(d.Name()); e == nil && pid != 1 {
				pids = append(pids, pid)
			}
		}
		return pids
	}
	if n := len(others()); n < 5 {
		t.Fatal("precondition: leftover processes", n)
	}
	e := EndLeftovers()
	if _, gone := os.Stat(record); gone != nil {
		t.Error("the runner deleted its own record", gone)
	}
	if e != nil {
		t.Fatal("end", e, others())
	}
	shm, e := os.ReadDir("/dev/shm")
	if left := others(); len(left) != 0 || e != nil || len(shm) != 0 {
		t.Fatal("left after the end", left, len(shm), e)
	}
	if e := EndLeftovers(); e != nil {
		t.Fatal("a second end with nothing left", e)
	}
}
