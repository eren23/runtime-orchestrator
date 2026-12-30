package execution

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"time"
)

type RuntimeStore interface {
	NextInput(context.Context, Activation) (Next, error)
	DispatchAction(context.Context, Activation) (bool, error)
	ReadDecision(context.Context, program.Input) (program.Output, bool, error)
	RecordDecision(context.Context, program.Input, program.Output) (program.Output, error)
	BlockActivation(context.Context, Activation, string) error
}
type Activities struct {
	Store RuntimeStore
	Gate  *capacity.Gate
	Poll  time.Duration // gap between two progress reads. Zero gives 500 ms.
	Wait  time.Duration // wait of one activity for progress. Zero gives 2 s.
}

func permanent(e error) error {
	if errors.Is(e, core.ErrExpired) || errors.Is(e, core.ErrContentUnavailable) || errors.Is(e, core.ErrDenied) || errors.Is(e, core.ErrConflict) || errors.Is(e, core.ErrInvalid) || errors.Is(e, core.ErrExhausted) || errors.Is(e, core.ErrNotFound) || errors.Is(e, core.ErrPolicyChanged) {
		return temporal.NewNonRetryableApplicationError("execution admission rejected", "admission", e)
	}
	return e
}
func (a *Activities) ExecutionNext(ctx context.Context, in Activation) (Next, error) {
	n, e := a.Store.NextInput(ctx, in)
	if e == nil && !n.Closed && !n.Pending {
		n.StateBytes = append([]byte(nil), n.Input.State...)
		n.EventBytes = append([]byte(nil), n.Input.Event.Data...)
		n.Input.State = nil
		n.Input.Event.Data = nil
	}
	return n, permanent(e)
}
func (a *Activities) executionDecide(ctx context.Context, wire StepInput) error {
	in := wire.Input
	if wire.StateBytes != nil {
		in.State = append([]byte(nil), wire.StateBytes...)
	}
	if wire.EventBytes != nil {
		in.Event.Data = append([]byte(nil), wire.EventBytes...)
	}
	if e := in.Validate(); e != nil {
		return permanent(e)
	}
	if _, ok, e := a.Store.ReadDecision(ctx, in); e != nil || ok {
		return permanent(e)
	}
	if program.IsOCI(in.ProgramVersion) {
		// An OCI step runs only on progress version 1 (executionDecideProgress).
		return permanent(core.ErrDenied)
	}
	out, e := (program.Scripted{}).Step(ctx, in)
	if e != nil {
		return permanent(e)
	}
	out = program.AssignIdentities(in.DecisionID, out)
	_, e = a.Store.RecordDecision(ctx, in, out)
	if errors.Is(e, core.ErrPolicyChanged) && in.ProgramVersion == "scripted/v1" {
		return nil
	} // NextInput re-evaluates the same grant at current policy.
	return permanent(e)
}
func (a *Activities) executionDispatch(ctx context.Context, in Activation) error {
	for i := 0; i < 33; i++ {
		done, e := a.Store.DispatchAction(ctx, in)
		if e != nil {
			return permanent(e)
		}
		if done {
			return nil
		}
	}
	return permanent(core.ErrExhausted)
}
func (a *Activities) ExecutionBlock(ctx context.Context, in Activation) error {
	return permanent(a.Store.BlockActivation(ctx, in, "progression_failed"))
}

// blockContext gives the block step a budget that outlasts an outage of the database. The step is idempotent
// and has no external effect. While it waits, the workflow runs, and the agent does not get the reason
// workflow_terminal. The options of each other step do not change.
func blockContext(ctx workflow.Context) workflow.Context {
	cleanup, _ := workflow.NewDisconnectedContext(ctx)
	return workflow.WithActivityOptions(cleanup, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: 15 * time.Minute, RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: 30 * time.Second}})
}
func Register(w worker.Worker, a *Activities) {
	w.RegisterWorkflow(AgentActivationScheduled)
	w.RegisterActivity(a)
}
