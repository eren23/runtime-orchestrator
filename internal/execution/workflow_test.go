package execution

import (
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"testing"
)

func TestRolloverPreservesActualActivationArguments(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	a := Activation{SchedulingVersion: 1, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", Generation: 7, CellID: "c", RoutingGeneration: 2}
	a.Seal()
	done := ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed}}
	e.RegisterActivity(&Activities{})
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(done, nil)
	e.OnActivity("ExecutionNext", mock.Anything, a).Return(Next{Input: program.Input{}}, nil)
	e.OnActivity("ExecutionDecideScheduled", mock.Anything, mock.Anything).Return(done, nil)
	e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
	var can *workflow.ContinueAsNewError
	if !errors.As(e.GetWorkflowError(), &can) {
		t.Fatal(e.GetWorkflowError())
	}
	var actual Activation
	var cp *ProgressCheckpoint
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &actual, &cp); err != nil || actual != a || cp != nil {
		t.Fatal(actual, cp, err)
	}
}
