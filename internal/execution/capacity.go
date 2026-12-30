package execution

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"time"
)

var processExecutionGate = capacity.NewGate(16, 4)

type SchedulingWait struct {
	Origin   time.Time
	Deadline time.Time
}
type ScheduledResult struct {
	Busy     *SchedulingWait `json:",omitempty"`
	Progress runtimewire.Progress
	// Old activity results need these fields to replay their original timer decisions.
	Waited     bool `json:",omitempty"`
	ReplyMerge bool `json:",omitempty"`
}

func (a *Activities) permit(ctx context.Context, k core.Scope, agent, decision string) (func(), *SchedulingWait, error) {
	release, ok := a.executionGate().Try(k.OrganizationID)
	if ok {
		return release, nil, nil
	}
	busy, err := a.capacityWait(ctx, k, agent, decision)
	return nil, busy, err
}
func (a *Activities) capacityWait(ctx context.Context, k core.Scope, agent, decision string) (*SchedulingWait, error) {
	s, ok := a.Store.(interface {
		SchedulingDeadline(context.Context, core.Scope, string, string) (time.Time, error)
	})
	if !ok {
		return nil, permanent(core.ErrDenied)
	}
	read, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	deadline, err := s.SchedulingDeadline(read, k, agent, decision)
	if err != nil {
		return nil, permanent(err)
	}
	if deadline.IsZero() {
		return nil, permanent(core.ErrInvalid)
	}
	return &SchedulingWait{Deadline: deadline}, nil
}
func (a *Activities) ExecutionDispatchScheduled(ctx context.Context, in Activation) (ScheduledResult, error) {
	release, busy, err := a.permit(ctx, in.Scope, in.AgentID, "")
	if err != nil {
		return ScheduledResult{}, err
	}
	if busy != nil {
		return a.dispatchBusy(ctx, in, busy)
	}
	defer release()
	if in.ProgressVersion == 1 {
		p, err := a.executionDispatchProgress(ctx, in)
		return a.physicalScheduled(ctx, in.Scope, in.AgentID, "", p, err)
	}
	err = a.executionDispatch(ctx, in)
	return a.physicalScheduled(ctx, in.Scope, in.AgentID, "", runtimewire.Progress{Version: 1, State: runtimewire.Completed}, err)
}

// dispatchBusy ends a gateway call that is at its deadline. The workflow gives a wait for a place no time after the
// deadline of a call, and the end of a call needs only the database and one short lookup. All other work waits for a place.
func (a *Activities) dispatchBusy(ctx context.Context, in Activation, busy *SchedulingWait) (ScheduledResult, error) {
	s, ok := a.Store.(interface {
		EndOverdueCall(context.Context, Activation) (runtimewire.Progress, bool, error)
	})
	if !ok || in.ProgressVersion != 1 {
		return ScheduledResult{Busy: busy}, nil
	}
	p, ended, err := s.EndOverdueCall(ctx, in)
	if err == nil && !ended {
		return ScheduledResult{Busy: busy}, nil
	}
	return ScheduledResult{Progress: p}, permanent(err)
}

// DeadlineMargin is the difference that the clocks of the workflow and of a worker can have at the deadline of a step.
const DeadlineMargin = 500 * time.Millisecond

func (a *Activities) ExecutionDecideScheduled(ctx context.Context, in ProgressStepInput) (ScheduledResult, error) {
	release, busy, err := a.permit(ctx, in.Activation.Scope, in.Activation.AgentID, in.Step.Input.DecisionID)
	if busy != nil && time.Until(busy.Deadline) < DeadlineMargin {
		// The workflow gives a wait for a place no time after the deadline. The tries of the activity give it, for the late read.
		return ScheduledResult{}, capacity.ErrBusy
	}
	if err != nil || busy != nil {
		return ScheduledResult{Busy: busy}, err
	}
	if in.Activation.ProgressVersion == 1 {
		p, err := a.pollDecision(ctx, in, release)
		return a.physicalScheduled(ctx, in.Activation.Scope, in.Activation.AgentID, in.Step.Input.DecisionID, p, err)
	}
	defer release()
	err = a.executionDecide(ctx, in.Step)
	return a.physicalScheduled(ctx, in.Activation.Scope, in.Activation.AgentID, in.Step.Input.DecisionID, runtimewire.Progress{Version: 1, State: runtimewire.Completed}, err)
}

func (a *Activities) executionGate() *capacity.Gate {
	if a.Gate != nil {
		return a.Gate
	}
	return processExecutionGate
}

func (a *Activities) pollDecision(ctx context.Context, in ProgressStepInput, release func()) (runtimewire.Progress, error) {
	poll, wait := a.Poll, a.Wait
	if poll <= 0 {
		poll = 500 * time.Millisecond
	}
	if wait <= 0 {
		wait = 2 * time.Second
	}
	until := time.Now().Add(wait)
	read := func(done func()) (runtimewire.Progress, error) {
		defer done()
		return a.executionDecideProgress(ctx, in)
	}
	p, err := read(release)
	// Only a known provisioning sandbox and a known running execution wait here. Each read uses
	// the original input and checks authority again. Unknown observations return to the workflow.
	for reads := 1; in.WaitForProgress && err == nil && reads < 1+2*int(wait/poll) && waitsForProgress(p); reads++ {
		if err = permanent(p.Validate()); err != nil {
			break
		}
		if again, e := waitForRead(ctx, poll, until, p.Deadline); !again {
			err = e
			break
		}
		nextRelease, ok := a.executionGate().Try(in.Activation.Scope.OrganizationID)
		if !ok {
			break
		}
		prior := p
		p, err = read(nextRelease)
		if err == nil {
			err = checkRead(prior, p)
		}
	}
	return p, err
}

func waitForRead(ctx context.Context, poll time.Duration, until, deadline time.Time) (bool, error) {
	remaining := time.Until(deadline)
	delay := min(poll, remaining, time.Until(until))
	if delay <= 0 {
		return false, nil
	}
	if poll >= remaining && remaining >= 200*time.Millisecond {
		delay = min(delay, remaining/2)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
	err := ctx.Err()
	return err == nil, err
}

func checkRead(prior, p runtimewire.Progress) error {
	if err := p.Validate(); err != nil {
		return permanent(err)
	}
	if p.State == runtimewire.Completed || p.State == runtimewire.Failed {
		return nil
	}
	if p.Phase == prior.Phase && p.StartedAt.Equal(prior.StartedAt) && p.Deadline.Equal(prior.Deadline) {
		return nil
	}
	if prior.Phase == "provisioning" && p.Phase == "execution" && !p.StartedAt.IsZero() && p.StartedAt.Before(prior.Deadline) {
		return nil
	}
	return permanent(core.ErrConflict)
}

func waitsForProgress(p runtimewire.Progress) bool {
	return (p.State == runtimewire.Running && p.Phase == "execution") || (p.State == runtimewire.Provisioning && p.Phase == "provisioning")
}

func (a *Activities) physicalScheduled(ctx context.Context, k core.Scope, agent, decision string, p runtimewire.Progress, err error) (ScheduledResult, error) {
	if errors.Is(err, capacity.ErrBusy) {
		wait, e := a.capacityWait(ctx, k, agent, decision)
		return ScheduledResult{Busy: wait}, e
	}
	return ScheduledResult{Progress: p}, err
}
