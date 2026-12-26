package execution

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// A sandbox that becomes ready during the activity starts its program in the same activity,
// and the activity sees the result in the same bounded wait.
func TestScheduledActivitySeesReadySandboxAndResultInOneWait(t *testing.T) {
	origin := time.Now()
	provisioning := runtimewire.Progress{Version: 1, State: runtimewire.Provisioning, Phase: "provisioning", Deadline: origin.Add(60 * time.Second)}
	started := origin.Add(800 * time.Millisecond)
	running := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: started, Deadline: started.Add(15 * time.Second)}
	s := &scheduledProgressStore{}
	s.observe = func() (runtimewire.Progress, error) {
		switch since := time.Since(origin); {
		case since < 800*time.Millisecond:
			return provisioning, nil
		case since < 1200*time.Millisecond:
			return running, nil
		default:
			done := running
			done.State = runtimewire.Completed
			return done, nil
		}
	}
	result, err := (&Activities{Store: s}).ExecutionDecideScheduled(context.Background(), scheduledProgressInput())
	if err != nil || result.Progress.State != runtimewire.Completed || s.recorded != 1 {
		t.Fatal("the activity returned before the ready sandbox ran its program", result.Progress.State, err, s.reads, s.recorded)
	}
	if s.reads < 3 || s.reads > 9 || time.Since(origin) > 2100*time.Millisecond {
		t.Fatal("the wait broke its read or time bound", s.reads, time.Since(origin))
	}
}

// Only the change from provisioning to an execution that started before the provisioning deadline is valid.
func TestScheduledActivityRefusesAnExecutionThatStartedAfterTheProvisioningDeadline(t *testing.T) {
	origin := time.Now()
	provisioning := runtimewire.Progress{Version: 1, State: runtimewire.Provisioning, Phase: "provisioning", Deadline: origin.Add(time.Second)}
	late := origin.Add(2 * time.Second)
	s := &scheduledProgressStore{}
	s.observe = func() (runtimewire.Progress, error) {
		if s.reads == 1 {
			return provisioning, nil
		}
		return runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: late, Deadline: late.Add(15 * time.Second)}, nil
	}
	_, err := (&Activities{Store: s}).ExecutionDecideScheduled(context.Background(), scheduledProgressInput())
	var application *temporal.ApplicationError
	if !errors.As(err, &application) || !application.NonRetryable() || s.reads != 2 || s.recorded != 0 {
		t.Fatal("the activity adopted an execution clock that the workflow refuses", err, s.reads, s.recorded)
	}
}

// The workflow looks again 250 ms after a provisioning observation. A pod that is ready at 3.6 s
// is seen in the activity that starts after it, not at the old 7 s poll.
func TestScheduledPollSeesReadySandboxSoon(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	a := progressActivation()
	origin := e.Now()
	readyAt := origin.Add(3600 * time.Millisecond)
	e.OnActivity("ExecutionDecideScheduled", mock.Anything, mock.Anything).Return(func(context.Context, ProgressStepInput) (ScheduledResult, error) {
		if e.Now().Before(readyAt) {
			return ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Provisioning, Phase: "provisioning", Deadline: origin.Add(60 * time.Second)}}, nil
		}
		return ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed}}, nil
	})
	e.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		cp := ProgressCheckpoint{Version: 1, Stage: "decide"}
		observations := 0
		return pollScheduled(ctx, "ExecutionDecideScheduled", scheduledProgressInput(), a, &cp, &observations)
	})
	if err := e.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if late := e.Now().Sub(readyAt); late < 0 || late > 250*time.Millisecond {
		t.Fatalf("the sandbox was ready at 3.6 s, but the poll saw it at %s", e.Now().Sub(origin))
	}
}

// A history from before the ready poll keeps the waits of 1, 2 and 4 s in the provisioning phase.
func TestScheduledReadyPollVersionKeepsOldProvisioningDelays(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	e.OnGetVersion("scheduled-step-ready-poll", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion).Once()
	a := progressActivation()
	origin := e.Now()
	readyAt := origin.Add(3600 * time.Millisecond)
	e.OnActivity("ExecutionDecideScheduled", mock.Anything, mock.Anything).Return(func(context.Context, ProgressStepInput) (ScheduledResult, error) {
		if e.Now().Before(readyAt) {
			return ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Provisioning, Phase: "provisioning", Deadline: origin.Add(60 * time.Second)}}, nil
		}
		return ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed}}, nil
	})
	e.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		cp := ProgressCheckpoint{Version: 1, Stage: "decide"}
		observations := 0
		return pollScheduled(ctx, "ExecutionDecideScheduled", scheduledProgressInput(), a, &cp, &observations)
	})
	if err := e.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if e.Now().Sub(origin) != 7*time.Second {
		t.Fatal("the default version changed the old provisioning waits", e.Now().Sub(origin))
	}
	e.AssertExpectations(t)
}
