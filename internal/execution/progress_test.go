package execution

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/testsuite"
	"testing"
	"time"
)

func progressActivation() Activation {
	a := Activation{Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", Generation: 1, CellID: "c", RoutingGeneration: 1, ProgressVersion: 1}
	a.Seal()
	return a
}

// scheduledActivation is progressActivation on scheduling version 1, the version of AgentActivationScheduled.
func scheduledActivation() Activation {
	a := progressActivation()
	a.SchedulingVersion = 1
	a.Seal()
	return a
}

// scheduledDispatch gives a progress observation as the result of ExecutionDispatchScheduled.
func scheduledDispatch(f func(context.Context, Activation) (runtimewire.Progress, error)) func(context.Context, Activation) (ScheduledResult, error) {
	return func(ctx context.Context, a Activation) (ScheduledResult, error) {
		p, err := f(ctx, a)
		return ScheduledResult{Progress: p}, err
	}
}

// scheduledDecide gives a progress observation as the result of ExecutionDecideScheduled.
func scheduledDecide(f func(context.Context, ProgressStepInput) (runtimewire.Progress, error)) func(context.Context, ProgressStepInput) (ScheduledResult, error) {
	return func(ctx context.Context, in ProgressStepInput) (ScheduledResult, error) {
		p, err := f(ctx, in)
		return ScheduledResult{Progress: p}, err
	}
}
func TestProgressVersionBoundWithoutChangingLegacyIdentity(t *testing.T) {
	a := progressActivation()
	old := a
	old.ProgressVersion = 0
	old.Seal()
	if a.ID() != old.ID() || a.Digest == old.Digest {
		t.Fatal("domain identity or version seal changed")
	}
	b, _ := json.Marshal(old)
	var wire map[string]any
	_ = json.Unmarshal(b, &wire)
	if _, ok := wire["ProgressVersion"]; ok {
		t.Fatal("legacy bytes changed")
	}
	a.ProgressVersion = 0
	if a.Validate() == nil {
		t.Fatal("unsealed version accepted")
	}
}
func TestProgressWorkflowWaitsBeyondTransportWithoutRetryingActivity(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	a := scheduledActivation()
	e.RegisterActivity(&Activities{})
	start := e.Now()
	deadline := start.Add(time.Minute)
	calls := 0
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(scheduledDispatch(func(context.Context, Activation) (runtimewire.Progress, error) {
		calls++
		state := runtimewire.Running
		if e.Now().Sub(start) >= 12*time.Second {
			state = runtimewire.Completed
		}
		return runtimewire.Progress{Version: 1, State: state, Deadline: deadline}, nil
	}))
	e.OnActivity("ExecutionNext", mock.Anything, a).Return(Next{Closed: true}, nil)
	e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
	if err := e.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if calls != 5 || e.Now().Sub(start) != 12*time.Second {
		t.Fatal("expected durable 1,2,4,5 timers", calls, e.Now().Sub(start))
	}
}
func TestProgressWorkflowUnknownAndDeadlineBlock(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		t.Run(map[bool]string{false: "deadline", true: "unknown"}[unknown], func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			e := suite.NewTestWorkflowEnvironment()
			a := scheduledActivation()
			e.RegisterActivity(&Activities{})
			start := e.Now()
			deadline := start.Add(3 * time.Second)
			state := runtimewire.Provisioning
			if unknown {
				deadline = start.Add(time.Hour)
				state = runtimewire.Unknown
			}
			calls, blocks := 0, 0
			e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(scheduledDispatch(func(context.Context, Activation) (runtimewire.Progress, error) {
				calls++
				return runtimewire.Progress{Version: 1, State: state, Deadline: deadline}, nil
			}))
			e.OnActivity("ExecutionBlock", mock.Anything, a).Return(func(context.Context, Activation) error { blocks++; return nil })
			e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
			if e.GetWorkflowError() == nil || blocks != 1 || calls > 9 {
				t.Fatal(e.GetWorkflowError(), blocks, calls)
			}
			if !unknown && e.Now().Sub(start) > 3*time.Second {
				t.Fatal("deadline reset")
			}
		})
	}
}
func TestProgressWorkflowCancellationBlocksWithoutAnotherPoll(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	a := scheduledActivation()
	e.RegisterActivity(&Activities{})
	deadline := e.Now().Add(time.Minute)
	calls, blocks := 0, 0
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(scheduledDispatch(func(context.Context, Activation) (runtimewire.Progress, error) {
		calls++
		return runtimewire.Progress{Version: 1, State: runtimewire.Running, Deadline: deadline}, nil
	}))
	e.OnActivity("ExecutionBlock", mock.Anything, a).Return(func(context.Context, Activation) error { blocks++; return nil })
	e.RegisterDelayedCallback(e.CancelWorkflow, 500*time.Millisecond)
	e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
	if e.GetWorkflowError() == nil || calls != 1 || blocks != 1 {
		t.Fatal(e.GetWorkflowError(), calls, blocks)
	}
}

func TestProgressWorkflowNeverSlidesOriginalDeadline(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	a := scheduledActivation()
	e.RegisterActivity(&Activities{})
	calls := 0
	start := e.Now()
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(scheduledDispatch(func(context.Context, Activation) (runtimewire.Progress, error) {
		calls++
		state := runtimewire.Running
		if calls == 5 {
			state = runtimewire.Completed
		}
		return runtimewire.Progress{Version: 1, State: state, Deadline: e.Now().Add(3 * time.Second)}, nil
	}))
	e.OnActivity("ExecutionNext", mock.Anything, a).Return(Next{Closed: true}, nil)
	e.OnActivity("ExecutionBlock", mock.Anything, a).Return(nil)
	e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
	if e.GetWorkflowError() == nil || e.Now().Sub(start) > 3*time.Second {
		t.Fatal("original deadline slid", e.GetWorkflowError(), e.Now().Sub(start))
	}
}

func TestProgressWorkflowAcceptsOnlyBoundedDurablePhaseTransition(t *testing.T) {
	for _, valid := range []bool{true, false} {
		t.Run(map[bool]string{true: "admitted_before_startup_deadline", false: "forged_late_start"}[valid], func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			e := suite.NewTestWorkflowEnvironment()
			a := scheduledActivation()
			e.RegisterActivity(&Activities{})
			start := e.Now()
			calls := 0
			e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(scheduledDispatch(func(context.Context, Activation) (runtimewire.Progress, error) {
				calls++
				if calls == 1 {
					return runtimewire.Progress{Version: 1, State: runtimewire.Provisioning, Phase: "provisioning", Deadline: start.Add(time.Second)}, nil
				}
				admitted := start.Add(500 * time.Millisecond)
				if !valid {
					admitted = start.Add(2 * time.Second)
				}
				state := runtimewire.Running
				if calls == 3 {
					state = runtimewire.Completed
				}
				return runtimewire.Progress{Version: 1, State: state, Phase: "execution", StartedAt: admitted, Deadline: admitted.Add(15 * time.Second)}, nil
			}))
			e.OnActivity("ExecutionNext", mock.Anything, a).Return(Next{Closed: true}, nil)
			e.OnActivity("ExecutionBlock", mock.Anything, a).Return(nil)
			e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
			if (e.GetWorkflowError() == nil) != valid {
				t.Fatal(e.GetWorkflowError(), valid)
			}
		})
	}
}
