package coordination

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"time"
)

const intentMemo = "orchestrator.command.v1"

type TemporalDelivery struct{ Client client.Client }

func (t TemporalDelivery) Deliver(ctx context.Context, in Intent) error {
	if in.SchedulingVersion != 1 {
		return core.ErrInvalid
	}
	id := WorkflowID(in.Scope, in.Command.OperationID)
	_, e := t.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, WorkflowExecutionErrorWhenAlreadyStarted: true, TaskQueue: in.TaskQueue(), WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL, WorkflowExecutionTimeout: 24 * time.Hour, Memo: map[string]interface{}{intentMemo: in}}, CommandWorkflow, in)
	if e == nil {
		return nil
	}
	// Any start error may be a lost successful reply. A description must prove
	// exact immutable intent, including tenant/run, command digest and ownership.
	desc, de := t.Client.DescribeWorkflowExecution(ctx, id, "")
	if de != nil {
		return e
	}
	info := desc.GetWorkflowExecutionInfo()
	if info == nil || info.GetType().GetName() != "CommandWorkflow" || desc.GetExecutionConfig().GetTaskQueue().GetName() != in.TaskQueue() {
		return core.ErrConflict
	}
	payload := info.GetMemo().GetFields()[intentMemo]
	if payload == nil {
		return core.ErrConflict
	}
	var got Intent
	if converter.GetDefaultDataConverter().FromPayload(payload, &got) != nil || got != in {
		return core.ErrConflict
	}
	var already *serviceerror.WorkflowExecutionAlreadyStarted
	if errors.As(e, &already) || ctx.Err() == nil {
		return nil
	}
	return e
}

type Progress struct {
	Intent Intent
	State  core.CommandState
}
type Activities struct {
	Store  core.Store
	Routes interface {
		ValidateRoute(context.Context, core.Scope, string, uint64) error
	}
}

func (a *Activities) Advance(ctx context.Context, p Progress) error {
	if p.State != core.Applied && p.State != core.Completed {
		return temporal.NewNonRetryableApplicationError("invalid receipt transition", "invalid", core.ErrInvalid)
	}
	if a.Routes != nil {
		if e := a.Routes.ValidateRoute(ctx, p.Intent.Scope, p.Intent.CellID, p.Intent.RoutingGeneration); e != nil {
			if errors.Is(e, core.ErrDenied) || errors.Is(e, core.ErrConflict) || errors.Is(e, core.ErrInvalid) || errors.Is(e, core.ErrNotFound) {
				return temporal.NewNonRetryableApplicationError("route rejected", "authority", e)
			}
			// Storage outages and request deadlines do not revoke route authority.
			// Keep the existing workflow alive so its activity can retry.
			return e
		}
	}
	r, e := a.Store.Receipt(ctx, p.Intent.Scope, p.Intent.Command.OperationID)
	if e != nil {
		return e
	}
	// Completed is a monotonic terminal receipt. Reply-loss retries never reverse it.
	if r.State == core.Completed || r.State == p.State {
		return nil
	}
	return a.Store.Advance(ctx, p.Intent.Scope, p.Intent.Command.OperationID, p.State)
}
func CommandWorkflow(ctx workflow.Context, in Intent) error {
	if in.SchedulingVersion != 1 {
		return core.ErrInvalid
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second, RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: 30 * time.Second}})
	// These receipts certify control-command processing only. They never certify
	// physical termination, configuration application at pools or agent behavior.
	for _, state := range []core.CommandState{core.Applied, core.Completed} {
		if e := workflow.ExecuteActivity(ctx, "Advance", Progress{in, state}).Get(ctx, nil); e != nil {
			return e
		}
	}
	return nil
}
func Register(w worker.Worker, a *Activities) {
	w.RegisterWorkflow(CommandWorkflow)
	w.RegisterActivity(a)
}
