package postgres

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/sdk/temporal"
)

// lateStep is a step in execution of an agent with its own code. The step has 1 s in the sandbox, and its code needs delay.
type lateStep struct {
	s        *Store
	k        core.Scope
	a        execution.Activation
	p        *progressProvider
	acts     execution.Activities
	look     func() (execution.ScheduledResult, error)
	deadline time.Time
	runner   atomic.Pointer[func()] // runs before each answer of the runner
}

func openLateStep(t *testing.T, delay time.Duration, lost bool) *lateStep {
	t.Helper()
	s, _ := database(t)
	ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(stop)
	l := &lateStep{s: s, acts: execution.Activities{Store: s, Gate: capacity.NewGate(1, 1)}}
	l.k, l.a, l.p = sandboxAgent(t, s, 1, 0, delay)
	l.p.loseRequest.Store(lost)
	l.p.beforeGetResult = func() {
		if f := l.runner.Load(); f != nil {
			(*f)()
		}
	}
	n, e := s.NextInput(ctx, l.a)
	if e != nil {
		t.Fatal(e)
	}
	l.look = func() (execution.ScheduledResult, error) {
		return l.acts.ExecutionDecideScheduled(ctx, execution.ProgressStepInput{Activation: l.a, Step: execution.StepInput{Input: n.Input}})
	}
	for l.deadline.IsZero() {
		r, e := l.look()
		if e != nil {
			t.Fatal(e)
		}
		if r.Progress.Phase == "execution" {
			l.deadline = r.Progress.Deadline
		}
	}
	return l
}

// finished checks that the agent took the result of the one start of its code.
func (l *lateStep) finished(t *testing.T) {
	t.Helper()
	if _, e := l.acts.ExecutionDispatchScheduled(context.Background(), l.a); e != nil {
		t.Fatal(e)
	}
	ranOnce(t, l.s, l.k, l.p)
}

// Intent: an outage that ends after the deadline of a step does not lose a result that the code gave in time.
// Preconditions: an agent with its own code. Its step has 1 s in the sandbox. Fault: no worker looks at the step from its start
// until its deadline is over. Witness: the sandbox provider, the starts of the code, the decision and the agent.
// Verdict: a result from before the deadline becomes the decision. Code that needed too much time gives no decision. Code
// that did not start before the deadline does not start later.
func TestStepIsReadAfterItsDeadline(t *testing.T) {
	for _, c := range []struct {
		name   string
		delay  time.Duration
		lost   bool
		state  runtimewire.ProgressState
		starts int32
	}{
		{"the code ended in time", 200 * time.Millisecond, false, runtimewire.Completed, 1},
		{"the code needed too much time", 5 * time.Second, false, "", 1},
		{"the request got lost", 0, true, runtimewire.Failed, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := openLateStep(t, c.delay, c.lost)
			time.Sleep(time.Until(l.deadline) + 100*time.Millisecond)
			seen := l.p.getResults.Load()
			r, e := l.look()
			if r.Progress.State != c.state && e == nil || (e != nil) != (c.state == "") {
				t.Fatal("the look after the deadline gave", r.Progress.State, e)
			}
			if l.p.launch.calls.Load() != c.starts || l.p.executes.Load() != 1 || l.p.getResults.Load()-seen != 1 {
				t.Fatal("starts", l.p.launch.calls.Load(), "requests", l.p.executes.Load(), "reads after the deadline", l.p.getResults.Load()-seen)
			}
			if c.state == runtimewire.Completed {
				l.finished(t)
				return
			}
			var decisions int
			if e = l.s.pool.QueryRow(context.Background(), `SELECT count(*) FROM agent_decisions`).Scan(&decisions); e != nil || decisions != 0 {
				t.Fatal("decisions", decisions, e)
			}
		})
	}
}

// Intent: a worker that cannot look at a finished step now looks again soon. The agent does not stop.
// Fault: at the first look after the deadline, no place is free, or the cluster or the runner gives no answer.
// Witness: the error of the activity, the starts of the code and the agent. Verdict: the first look is an error that permits
// more tries. The next look gives the result.
func TestLateReadWithNoAnswerTriesAgain(t *testing.T) {
	for _, c := range []struct {
		name  string
		fault func(*lateStep) func()
	}{
		{"no place is free", func(l *lateStep) func() {
			free, ok := l.acts.Gate.Try("org")
			if !ok {
				t.Fatal("no place")
			}
			return free
		}},
		{"the cluster does not find the sandbox ready", func(l *lateStep) func() {
			set := func(at time.Time) { l.p.mu.Lock(); l.p.ready = at; l.p.mu.Unlock() }
			set(time.Now().Add(time.Hour))
			return func() { set(time.Time{}) }
		}},
		{"the runner does not answer", func(l *lateStep) func() {
			gone := func() { panic(http.ErrAbortHandler) }
			l.runner.Store(&gone)
			return func() { l.runner.Store(nil) }
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			l := openLateStep(t, 200*time.Millisecond, false)
			time.Sleep(time.Until(l.deadline) + 100*time.Millisecond)
			end := c.fault(l)
			r, e := l.look()
			var app *temporal.ApplicationError
			if e == nil || errors.As(e, &app) && app.NonRetryable() {
				t.Fatal("the look has no more tries", r, e)
			}
			end()
			if r, e = l.look(); e != nil || r.Progress.State != runtimewire.Completed {
				t.Fatal("the next look", r, e)
			}
			l.finished(t)
		})
	}
}

// Intent: the tries of a late look end. Fault: the sandbox gives no answer until its cleanup is due. Witness: the answer of
// the activity. Verdict: the step has failed.
func TestLateReadEndsWithTheSandbox(t *testing.T) {
	l := openLateStep(t, 200*time.Millisecond, false)
	time.Sleep(time.Until(l.deadline) + 100*time.Millisecond)
	l.p.mu.Lock()
	l.p.ready = time.Now().Add(time.Hour)
	l.p.mu.Unlock()
	if _, e := l.s.pool.Exec(context.Background(), `UPDATE runtime_attempts SET placement=convert_to(jsonb_set(convert_from(placement,'UTF8')::jsonb,'{Deadline}',to_jsonb(clock_timestamp()-interval '31 seconds'))::text,'UTF8')`); e != nil {
		t.Fatal(e)
	}
	if r, e := l.look(); e != nil || r.Progress.State != runtimewire.Failed {
		t.Fatal("the look did not end", r, e)
	}
}

// openStepBeforeItsDeadline is a step whose code ended long ago, at the time left before the deadline.
func openStepBeforeItsDeadline(t *testing.T, left time.Duration) *lateStep {
	t.Helper()
	l := openLateStep(t, 100*time.Millisecond, false)
	time.Sleep(time.Until(l.deadline) - left)
	return l
}

// Intent: a small difference of two clocks does not stop an agent. The clock of the workflow can say that the deadline is over
// when the clock of the worker does not. The workflow then takes this look as the last one. Fault: a look just before the
// deadline, and the runner, the cluster or the worker has no answer before it. Witness: the answer of the activity.
// Verdict: the look gives the result, or an error that permits more tries. It never says "wait" or "unknown".
func TestLastLookOfAClockThatIsAhead(t *testing.T) {
	t.Run("the runner is slow", func(t *testing.T) {
		l := openStepBeforeItsDeadline(t, 200*time.Millisecond)
		slow := func() { time.Sleep(300 * time.Millisecond) }
		l.runner.Store(&slow)
		if r, e := l.look(); e != nil || r.Progress.State != runtimewire.Completed {
			t.Fatal(r, e)
		}
		l.finished(t)
	})
	t.Run("the cluster answers after the deadline", func(t *testing.T) {
		l := openStepBeforeItsDeadline(t, 650*time.Millisecond)
		l.p.mu.Lock()
		time.AfterFunc(700*time.Millisecond, l.p.mu.Unlock)
		if r, e := l.look(); e != nil || r.Progress.State != runtimewire.Completed {
			t.Fatal(r, e)
		}
		l.finished(t)
	})
	t.Run("no place is free", func(t *testing.T) {
		l := openStepBeforeItsDeadline(t, 700*time.Millisecond)
		free, _ := l.acts.Gate.Try("org")
		if r, e := l.look(); e != nil || r.Busy == nil || !r.Busy.Deadline.Equal(l.deadline) {
			t.Fatal("before the deadline, the workflow waits", r, e)
		}
		time.Sleep(time.Until(l.deadline) - 200*time.Millisecond)
		if r, e := l.look(); !errors.Is(e, capacity.ErrBusy) {
			t.Fatal(r, e)
		}
		free()
		if r, e := l.look(); e != nil || r.Progress.State != runtimewire.Completed {
			t.Fatal(r, e)
		}
		l.finished(t)
	})
}

// Intent: the late read does not delay a result that is there. The time of the run can end with the step, and then a late
// decision has no authority. Fault: a look 300 ms before the deadline. Witness: the clock. Verdict: the look gives the result
// before the deadline.
func TestResultBeforeTheDeadlineIsReadAtOnce(t *testing.T) {
	l := openStepBeforeItsDeadline(t, 300*time.Millisecond)
	if r, e := l.look(); e != nil || r.Progress.State != runtimewire.Completed || !time.Now().Before(l.deadline) {
		t.Fatal(r, e, time.Since(l.deadline))
	}
	l.finished(t)
}
