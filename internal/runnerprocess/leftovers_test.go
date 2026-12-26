package runnerprocess

import (
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"syscall"
	"testing"
	"time"
)

// Intent: the end of the leftover processes runs only in the runner that is PID 1 of its container. Precondition: the
// test process is not PID 1. Witness: the error. Invariant: kill(-1) never runs outside a container, because it reaches
// each process of the user. Verdict: ErrDenied.
func TestEndLeftoversNeedsPIDOne(t *testing.T) {
	if e := EndLeftovers(); !errors.Is(e, core.ErrDenied) {
		t.Fatal("the end of the leftover processes ran outside PID 1", e)
	}
}

// Intent: the reap loop stops at its 5 s deadline also when a survivor keeps forking short-lived children. Else the
// runner holds its lock until the pod deadline. Precondition: a fake wait4 that reaps a child on each pass and moves a
// fake clock by 1 s. Fault: no pass returns 0 (no child is running and not reaped). Witness: the error and the passes.
// Invariant: no pass starts after the deadline. Bound: after 1000 passes the fake gives ECHILD, so a loop with no
// deadline ends. Verdict: "a leftover process did not end" after at most 6 passes.
func TestReapStopsAtTheDeadlineWhenChildrenKeepComing(t *testing.T) {
	clock, passes := time.Unix(0, 0), 0
	wait4 := func() (int, error) {
		if passes++; passes > 1000 {
			return 0, syscall.ECHILD
		}
		clock = clock.Add(time.Second)
		return 7, nil
	}
	e := reap(wait4, func() time.Time { return clock })
	if e == nil || e.Error() != "a leftover process did not end" || passes > 6 {
		t.Fatalf("the reap loop ran past its deadline: passes %d, fake time %s, error %v", passes, clock.Sub(time.Unix(0, 0)), e)
	}
}
