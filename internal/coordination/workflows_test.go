package coordination

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"strings"
	"testing"
)

func TestCommandWorkflowReplyLossRetry(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	s := core.NewMemory()
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "key", Kind: core.CommandCancel, ExpectedRevision: 1})
	a := &Activities{Store: s}
	env.RegisterActivity(a)
	calls := 0
	env.OnActivity(a.Advance, mock.Anything, mock.Anything).Return(func(ctx context.Context, p Progress) error {
		if e := a.Advance(ctx, p); e != nil {
			return e
		}
		calls++
		if calls == 1 {
			return errors.New("successful activity reply lost")
		}
		return nil
	})
	env.ExecuteWorkflow(CommandWorkflow, Intent{SchedulingVersion: 1, Scope: k, Command: CommandIdentity{OperationID: "cancel"}})
	if e := env.GetWorkflowError(); e != nil {
		t.Fatal(e)
	}
	r, _ := s.Receipt(ctx, k, "cancel")
	x, _ := s.Get(ctx, k)
	if calls != 3 || r.State != core.Completed || !x.Fenced {
		t.Fatal(calls, r, x)
	}
}

type routeValidatorFunc func(context.Context, core.Scope, string, uint64) error

func (f routeValidatorFunc) ValidateRoute(ctx context.Context, scope core.Scope, cell string, generation uint64) error {
	return f(ctx, scope, cell, generation)
}

func TestCommandWorkflowRetriesTransientRouteFailure(t *testing.T) {
	for _, fault := range []struct {
		name string
		err  error
	}{
		{"storage", errors.New("temporary database connection failure")},
		{"deadline", context.DeadlineExceeded},
	} {
		t.Run(fault.name, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			ctx := context.Background()
			store := core.NewMemory()
			scope := core.Scope{OrganizationID: "org", ExperimentID: "run"}
			if _, err := store.Create(ctx, scope, core.Budget{}); err != nil {
				t.Fatal(err)
			}
			if _, err := store.Accept(ctx, scope, core.Command{OperationID: "op", IdempotencyKey: "key", Kind: core.CommandUpdate, ExpectedRevision: 1, Payload: []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)}); err != nil {
				t.Fatal(err)
			}
			calls := 0
			activities := &Activities{Store: store, Routes: routeValidatorFunc(func(context.Context, core.Scope, string, uint64) error {
				calls++
				if calls == 1 {
					return fault.err
				}
				return nil
			})}
			env.RegisterActivity(activities)
			env.ExecuteWorkflow(CommandWorkflow, Intent{SchedulingVersion: 1, Scope: scope, Command: CommandIdentity{OperationID: "op"}, CellID: "local", RoutingGeneration: 1})
			if err := env.GetWorkflowError(); err != nil {
				t.Fatalf("transient route failure permanently failed command: %v", err)
			}
			receipt, err := store.Receipt(ctx, scope, "op")
			if err != nil || receipt.State != core.Completed || calls != 3 {
				t.Fatalf("receipt=%+v route calls=%d error=%v", receipt, calls, err)
			}
		})
	}
}

func TestCommandActivityAuthorityRejectionIsNonRetryable(t *testing.T) {
	for _, cause := range []error{core.ErrDenied, core.ErrConflict, core.ErrInvalid, core.ErrNotFound} {
		t.Run(cause.Error(), func(t *testing.T) {
			activities := &Activities{Routes: routeValidatorFunc(func(context.Context, core.Scope, string, uint64) error { return cause })}
			err := activities.Advance(context.Background(), Progress{State: core.Applied})
			var application *temporal.ApplicationError
			if !errors.As(err, &application) || !application.NonRetryable() || !errors.Is(err, cause) {
				t.Fatalf("authority rejection must remain nonretryable: %v", err)
			}
		})
	}
}

type startCounter struct {
	client.Client
	starts int
}

func (c *startCounter) ExecuteWorkflow(context.Context, client.StartWorkflowOptions, interface{}, ...interface{}) (client.WorkflowRun, error) {
	c.starts++
	return nil, errors.New("no server")
}
func (c *startCounter) DescribeWorkflowExecution(context.Context, string, string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	return nil, errors.New("no server")
}

// Every accepted command has scheduling version 1 (command_scheduling). Workers poll only the control queue, so
// delivery and the workflow refuse an intent of version 0 before a start or an activity.
func TestCommandDeliveryRefusesSchedulingVersionZero(t *testing.T) {
	in := Intent{Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, Command: CommandIdentity{OperationID: "cancel"}, CellID: "c", RoutingGeneration: 1}
	c := &startCounter{}
	if e := (TemporalDelivery{Client: c}).Deliver(context.Background(), in); !errors.Is(e, core.ErrInvalid) || c.starts != 0 {
		t.Fatal("scheduling version 0 delivered", e, c.starts)
	}
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	a := &Activities{Store: core.NewMemory()}
	env.RegisterActivity(a)
	calls := 0
	env.OnActivity(a.Advance, mock.Anything, mock.Anything).Return(func(context.Context, Progress) error { calls++; return nil })
	env.ExecuteWorkflow(CommandWorkflow, in)
	if e := env.GetWorkflowError(); e == nil || !strings.Contains(e.Error(), "invalid") || calls != 0 {
		t.Fatal("scheduling version 0 ran", e, calls)
	}
	if in.SchedulingVersion = 1; in.TaskQueue() != ControlTaskQueue("c") {
		t.Fatal("command queue", in.TaskQueue())
	}
}
