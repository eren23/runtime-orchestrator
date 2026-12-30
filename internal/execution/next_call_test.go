package execution

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"reflect"
	"strings"
	"testing"
	"time"
)

func callAt(operation string, deadline time.Time) ScheduledResult {
	return ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "gateway", Operation: operation, Deadline: deadline}}
}

// Intent: an agent can ask a model more than one question in one decision. Each call has its own deadline.
// Preconditions: two calls. The first one runs for more than one observation, and then the second one starts. Its deadline
// is later or earlier than the first one, because two gateways can have different times.
// Witness: the number of results that the workflow reads. Verdict: no error, and the workflow reads all results.
func TestSecondCallOfADecisionHasItsOwnDeadline(t *testing.T) {
	first := mergeOrigin.Add(time.Minute)
	for _, second := range []time.Time{first.Add(time.Minute), first.Add(-30 * time.Second)} {
		mergeReads(t, ProgressCheckpoint{Version: 1, Stage: "dispatch"}, callAt("one", first), callAt("one", first), callAt("two", second), callAt("two", second), mergeCompleted)
	}
}

// Intent: the deadline of one call never moves. Fault: a later observation of the same call, or of a call with no name, has a
// different deadline. Witness: the error of the workflow. Verdict: a conflict.
func TestDeadlineOfOneCallNeverMoves(t *testing.T) {
	first := mergeOrigin.Add(time.Minute)
	for _, operation := range []string{"one", ""} {
		if _, e := mergePoll(t, ProgressCheckpoint{Version: 1, Stage: "dispatch"}, callAt("one", first), callAt(operation, first.Add(time.Second))); e == nil || !strings.Contains(e.Error(), core.ErrConflict.Error()) {
			t.Error("the deadline of the call", operation, "moved", e)
		}
	}
}

// Intent: the code replays a history from a rolling deploy. The activity gave the names of the calls, and an old workflow worker
// ended with a conflict. Fault: a history with no version marker. Witness: the error. Verdict: the same conflict.
func TestSecondCallInAnOldHistoryStaysAConflict(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.OnGetVersion("scheduled-dispatch-next-call", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
	first := mergeOrigin.Add(time.Minute)
	if _, err := mergePollIn(e, ProgressCheckpoint{Version: 1, Stage: "dispatch"}, callAt("one", first), callAt("two", first.Add(time.Minute))); err == nil || !strings.Contains(err.Error(), core.ErrConflict.Error()) {
		t.Fatal(err)
	}
}

// Intent: a result that waited too long for the workflow does not stop the agent. The end of the call is in the database.
// Fault: the worker process dies after its activity gave the result. The next worker gets the workflow 10 s later, and the
// deadline of the call was at 8 s. Witness: the clock at the start of each look, and the error of the workflow.
// Verdict: the workflow looks one more time, at once. An open call or an open step in that look, and a history with no
// marker, end as before.
func TestLateResultGetsOneMoreLook(t *testing.T) {
	deadline := mergeOrigin.Add(8 * time.Second)
	running, busy := callAt("one", deadline), ScheduledResult{Busy: &SchedulingWait{Deadline: deadline}}
	other := ScheduledResult{Busy: &SchedulingWait{Deadline: deadline.Add(time.Minute)}}
	step := mergeResult(runtimewire.Running, "execution", false)
	step.Progress.Deadline = deadline
	for _, c := range []struct {
		name, stage string
		old         bool
		results     []ScheduledResult
		reason      string
	}{
		{"the call ran", "dispatch", false, []ScheduledResult{running, mergeCompleted}, ""},
		{"no place was free", "dispatch", false, []ScheduledResult{busy, mergeCompleted}, ""},
		{"no place was free for the next action", "dispatch", false, []ScheduledResult{running, other, mergeCompleted}, ""},
		{"the next action waits for a place", "dispatch", false, []ScheduledResult{running, other, other, mergeCompleted}, ""},
		{"the call still runs", "dispatch", false, []ScheduledResult{running, running}, "progress_deadline"},
		{"still no place", "dispatch", false, []ScheduledResult{busy, busy}, "scheduling_deadline"},
		{"a call in an old history", "dispatch", true, []ScheduledResult{running}, "progress_deadline"},
		{"no place in an old history", "dispatch", true, []ScheduledResult{busy}, "scheduling_deadline"},
		{"a step in a sandbox ran", "decide", false, []ScheduledResult{step, mergeCompleted}, ""},
		{"no place was free for a step", "decide", false, []ScheduledResult{busy, mergeCompleted}, ""},
		{"no place was free after the step", "decide", false, []ScheduledResult{step, other, mergeCompleted}, ""},
		{"a step still runs", "decide", false, []ScheduledResult{step, step}, "progress_deadline"},
		{"a step in an old history", "decide", true, []ScheduledResult{step}, "progress_deadline"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			e := suite.NewTestWorkflowEnvironment()
			e.SetStartTime(mergeOrigin)
			e.RegisterActivity(&Activities{})
			if c.old {
				e.OnGetVersion("scheduled-dispatch-next-call", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
				e.OnGetVersion("scheduled-step-late-look", workflow.DefaultVersion, workflow.Version(1)).Return(workflow.DefaultVersion)
				e.OnGetVersion(mock.Anything, workflow.DefaultVersion, workflow.Version(1)).Return(workflow.Version(1))
			}
			var looks []time.Duration
			late := func() time.Duration {
				looks = append(looks, e.Now().Sub(mergeOrigin))
				if len(looks) == 1 {
					return 10 * time.Second
				}
				return 0
			}
			name, arg := "ExecutionDispatchScheduled", any(progressActivation())
			if c.stage == "decide" {
				name, arg = "ExecutionDecideScheduled", scheduledProgressInput()
				e.OnActivity(name, mock.Anything, mock.Anything).Return(func(context.Context, ProgressStepInput) (ScheduledResult, error) { return c.results[len(looks)-1], nil }).AfterFn(late)
			} else {
				e.OnActivity(name, mock.Anything, mock.Anything).Return(func(context.Context, Activation) (ScheduledResult, error) { return c.results[len(looks)-1], nil }).AfterFn(late)
			}
			cp, observations := ProgressCheckpoint{Version: 1, Stage: c.stage}, 0
			e.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
				return pollScheduled(ctx, name, arg, progressActivation(), &cp, &observations)
			})
			var app *temporal.ApplicationError
			reason := ""
			if errors.As(e.GetWorkflowError(), &app) {
				reason = app.Type()
			}
			want := []time.Duration{0, 10 * time.Second, 10 * time.Second, 11 * time.Second}[:len(c.results)]
			if reason != c.reason || !reflect.DeepEqual(looks, want) {
				t.Fatal("end", reason, e.GetWorkflowError(), "looks", looks)
			}
		})
	}
}

// Intent: a late result does not break the state that the next run of the workflow gets. Fault: the last look of a run gives
// no free place, and the workflow gets it after the deadline. Witness: the check of the next run.
// Verdict: the checkpoint is valid, so the next run looks again.
func TestLateResultAtTheEndOfARunLeavesAValidCheckpoint(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.SetStartTime(mergeOrigin)
	e.RegisterActivity(&Activities{})
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, mock.Anything).Return(ScheduledResult{Busy: &SchedulingWait{Deadline: mergeOrigin.Add(8 * time.Second)}}, nil).After(10 * time.Second)
	cp, observations := ProgressCheckpoint{Version: 1, Stage: "dispatch"}, 127
	e.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
		return pollScheduled(ctx, "ExecutionDispatchScheduled", progressActivation(), progressActivation(), &cp, &observations)
	})
	var next *workflow.ContinueAsNewError
	if e := e.GetWorkflowError(); !errors.As(e, &next) || cp.Validate(progressActivation()) != nil {
		t.Fatal(e, cp.Wait, cp.Validate(progressActivation()))
	}
}

// Intent: an outage of the database does not stop an agent. Fault: each try of an activity fails until the end of the outage,
// at once or after 9 s. Witness: the error of the workflow and the block step. Verdict: the workflow goes on after the outage.
// The test environment gives an activity 10 tries at most. The two outages end before that.
func TestActivitiesOutlastAnOutage(t *testing.T) {
	for _, c := range []struct{ outage, try time.Duration }{{30 * time.Second, 0}, {100 * time.Second, 9 * time.Second}} {
		var suite testsuite.WorkflowTestSuite
		e := suite.NewTestWorkflowEnvironment()
		e.SetStartTime(mergeOrigin)
		e.RegisterActivity(&Activities{})
		down := func() error {
			if e.Now().Sub(mergeOrigin) < c.outage {
				return errors.New("database down")
			}
			return nil
		}
		blocked := false
		e.OnActivity("ExecutionDispatchScheduled", mock.Anything, mock.Anything).Return(func(context.Context, Activation) (ScheduledResult, error) { return mergeCompleted, down() }).After(c.try)
		e.OnActivity("ExecutionNext", mock.Anything, mock.Anything).Return(Next{Closed: true}, nil)
		e.OnActivity("ExecutionBlock", mock.Anything, mock.Anything).Return(func(context.Context, Activation) error { blocked = true; return nil })
		a := progressActivation()
		a.SchedulingVersion = 1
		a.Seal()
		e.ExecuteWorkflow(AgentActivationScheduled, a, (*ProgressCheckpoint)(nil))
		if e.GetWorkflowError() != nil || blocked {
			t.Error("an outage of", c.outage, "with tries of", c.try, "blocked", blocked, e.GetWorkflowError())
		}
	}
}

// Intent: only an error that can go away uses the five minutes. Witness: the retry flag of the error. Verdict: each refusal of
// the store ends the activity at once, also a changed policy. An error of the connection does not.
func TestRefusalsEndAnActivityAtOnce(t *testing.T) {
	var app *temporal.ApplicationError
	for _, e := range []error{core.ErrPolicyChanged, core.ErrNotFound, core.ErrConflict, core.ErrDenied, core.ErrInvalid, core.ErrExhausted, core.ErrExpired, core.ErrContentUnavailable} {
		if !errors.As(permanent(e), &app) || !app.NonRetryable() {
			t.Error("the activity tries again after", e)
		}
	}
	if e := errors.New("database down"); permanent(e) != e || permanent(nil) != nil {
		t.Error("an outage ends the activity")
	}
}
