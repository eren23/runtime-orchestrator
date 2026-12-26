package execution

import (
	"bytes"
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"testing"
	"time"
)

func TestProgressRolloverRetainsPollDeadlineAndUnknownBudget(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	a := scheduledActivation()
	deadline := e.Now().Add(time.Hour)
	calls := 0
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(scheduledDispatch(func(context.Context, Activation) (runtimewire.Progress, error) {
		calls++
		state := runtimewire.Running
		if calls == 128 {
			state = runtimewire.Unknown
		}
		return runtimewire.Progress{Version: 1, State: state, Phase: "gateway", Deadline: deadline}, nil
	}))
	e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
	var can *workflow.ContinueAsNewError
	if !errors.As(e.GetWorkflowError(), &can) {
		t.Fatal("missing bounded continuation", e.GetWorkflowError())
	}
	var actual Activation
	var checkpoint ProgressCheckpoint
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &actual, &checkpoint); err != nil {
		t.Fatal(err)
	}
	if actual != a || checkpoint.Stage != "dispatch" || checkpoint.Poll.UnknownCount != 1 || !checkpoint.Poll.Deadline.Equal(deadline) || checkpoint.Poll.Backoff != 3 || calls != 128 {
		t.Fatal(actual, checkpoint, calls)
	}
	resumed := suite.NewTestWorkflowEnvironment()
	resumed.RegisterActivity(&Activities{})
	resumed.SetStartTime(e.Now())
	remaining := 0
	resumed.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(scheduledDispatch(func(context.Context, Activation) (runtimewire.Progress, error) {
		remaining++
		return runtimewire.Progress{Version: 1, State: runtimewire.Unknown, Phase: "gateway", Deadline: deadline}, nil
	}))
	resumed.OnActivity("ExecutionBlock", mock.Anything, a).Return(nil)
	resumed.ExecuteWorkflow(AgentActivationScheduled, a, &checkpoint)
	if resumed.GetWorkflowError() == nil || remaining != 7 {
		t.Fatal("unknown budget reset on continuation", remaining, resumed.GetWorkflowError())
	}
}

func TestProgressRolloverCarriesExactPendingDecisionBytes(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	a := scheduledActivation()
	deadline := e.Now().Add(time.Hour)
	calls := 0
	script := program.Script{Version: "scripted/v1", CopyEvent: true}
	input := program.Input{Version: 1, Scope: a.Scope, AgentID: a.AgentID, ActivationID: a.ID(), ActivationGeneration: a.Generation, DecisionID: program.DecisionID(a.ID(), 0), ProgramVersion: script.Version, ProgramDigest: script.Digest(), Program: &script, Event: program.Event{ID: "e", Kind: "input"}, PolicyRevision: 1, CellID: a.CellID, RoutingGeneration: a.RoutingGeneration}
	state, event := []byte(` {"state":"<>&"} `), []byte(` {"n":9007199254740993} `)
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(scheduledDispatch(func(context.Context, Activation) (runtimewire.Progress, error) {
		calls++
		status := runtimewire.Running
		if calls == 128 {
			status = runtimewire.Completed
		}
		return runtimewire.Progress{Version: 1, State: status, Deadline: deadline}, nil
	}))
	e.OnActivity("ExecutionNext", mock.Anything, a).Return(Next{Input: input, StateBytes: state, EventBytes: event}, nil)
	e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
	var can *workflow.ContinueAsNewError
	if !errors.As(e.GetWorkflowError(), &can) {
		t.Fatal(e.GetWorkflowError())
	}
	var actual Activation
	var checkpoint ProgressCheckpoint
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &actual, &checkpoint); err != nil {
		t.Fatal(err)
	}
	if checkpoint.Validate(a) != nil || checkpoint.Stage != "decide" || !bytes.Equal(checkpoint.Step.StateBytes, state) || !bytes.Equal(checkpoint.Step.EventBytes, event) {
		t.Fatal(checkpoint)
	}
	resumed := suite.NewTestWorkflowEnvironment()
	resumed.RegisterActivity(&Activities{})
	decides := 0
	resumed.OnActivity("ExecutionDecideScheduled", mock.Anything, mock.Anything).Return(scheduledDecide(func(_ context.Context, in ProgressStepInput) (runtimewire.Progress, error) {
		decides++
		if !bytes.Equal(in.Step.StateBytes, state) || !bytes.Equal(in.Step.EventBytes, event) {
			t.Error("bytes changed")
		}
		return runtimewire.Progress{Version: 1, State: runtimewire.Completed}, nil
	}))
	resumed.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed}}, nil)
	resumed.OnActivity("ExecutionNext", mock.Anything, a).Return(Next{Closed: true}, nil)
	resumed.ExecuteWorkflow(AgentActivationScheduled, a, &checkpoint)
	if resumed.GetWorkflowError() != nil || decides != 1 {
		t.Fatal(resumed.GetWorkflowError(), decides)
	}
	invalid := checkpoint
	invalid.Stage = "other"
	if invalid.Validate(a) == nil {
		t.Fatal("unknown stage accepted")
	}
	invalid = checkpoint
	invalid.Version = 2
	if invalid.Validate(a) == nil {
		t.Fatal("unknown checkpoint accepted")
	}
}

func TestProgressGatewayOmittedCheckpointPhaseKeepsUnknownBudget(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	a := scheduledActivation()
	deadline := e.Now().Add(time.Minute)
	checkpoint := &ProgressCheckpoint{Version: 1, Stage: "dispatch", Poll: ProgressPoll{Backoff: 3, UnknownCount: 7, Deadline: deadline}}
	calls := 0
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(scheduledDispatch(func(context.Context, Activation) (runtimewire.Progress, error) {
		calls++
		return runtimewire.Progress{Version: 1, State: runtimewire.Unknown, Phase: "gateway", Deadline: deadline}, nil
	}))
	e.OnActivity("ExecutionBlock", mock.Anything, a).Return(nil)
	e.ExecuteWorkflow(AgentActivationScheduled, a, checkpoint)
	var app *temporal.ApplicationError
	if !errors.As(e.GetWorkflowError(), &app) || app.Type() != "progress_unknown" || calls != 1 {
		t.Fatal("omitted phase reset or conflicted with unknown budget", e.GetWorkflowError(), calls)
	}
}
