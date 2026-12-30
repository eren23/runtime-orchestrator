package execution

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// ErrHeld says that a pause came before the reservation of the step. The activation is closed, and the resume starts the agent again.
var ErrHeld = errors.New("the step waits for the resume of the run")

type ProgressStepInput struct {
	Activation      Activation
	Step            StepInput
	WaitForProgress bool `json:",omitempty"`
}
type ProgressStore interface {
	DispatchActionProgress(context.Context, Activation) (runtimewire.Progress, error)
	RemoteStepProgress(context.Context, Activation, program.Input) (program.Output, runtimewire.Progress, error)
}

func (a *Activities) executionDispatchProgress(ctx context.Context, in Activation) (runtimewire.Progress, error) {
	if in.ProgressVersion != 1 || in.Validate() != nil {
		return runtimewire.Progress{}, permanent(core.ErrInvalid)
	}
	s, ok := a.Store.(ProgressStore)
	if !ok {
		return runtimewire.Progress{}, permanent(core.ErrDenied)
	}
	p, err := s.DispatchActionProgress(ctx, in)
	return p, permanent(err)
}
func (a *Activities) executionDecideProgress(ctx context.Context, wire ProgressStepInput) (runtimewire.Progress, error) {
	done := runtimewire.Progress{Version: 1, State: runtimewire.Completed}
	if wire.Activation.ProgressVersion != 1 || wire.Activation.Validate() != nil {
		return done, permanent(core.ErrInvalid)
	}
	in := wire.Step.Input
	if wire.Step.StateBytes != nil {
		in.State = append([]byte(nil), wire.Step.StateBytes...)
	}
	if wire.Step.EventBytes != nil {
		in.Event.Data = append([]byte(nil), wire.Step.EventBytes...)
	}
	if in.Validate() != nil || in.ActivationID != wire.Activation.ID() || in.ActivationGeneration != wire.Activation.Generation || in.Scope != wire.Activation.Scope || in.AgentID != wire.Activation.AgentID {
		return done, permanent(core.ErrInvalid)
	}
	if _, ok, err := a.Store.ReadDecision(ctx, in); err != nil || ok {
		return done, permanent(err)
	}
	if !program.IsOCI(in.ProgramVersion) {
		return done, a.executionDecide(ctx, wire.Step)
	}
	s, ok := a.Store.(ProgressStore)
	if !ok {
		return done, permanent(core.ErrDenied)
	}
	out, p, err := s.RemoteStepProgress(ctx, wire.Activation, in)
	if errors.Is(err, ErrHeld) {
		return done, nil
	}
	if err != nil || p.State != runtimewire.Completed {
		return p, permanent(err)
	}
	out = program.AssignIdentities(in.DecisionID, out)
	_, err = a.Store.RecordDecision(ctx, in, out)
	if errors.Is(err, core.ErrPolicyChanged) || errors.Is(err, core.ErrDenied) {
		if q, ok := a.Store.(interface {
			QuarantineRuntime(context.Context, program.Input, string) error
		}); ok {
			if qe := q.QuarantineRuntime(ctx, in, "runtime_authority_denied"); qe != nil {
				return done, qe
			}
		}
		return done, permanent(core.ErrDenied)
	}
	return done, permanent(err)
}
