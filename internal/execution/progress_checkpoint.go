package execution

import (
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"time"
)

// ProgressCheckpoint is workflow-owned continuation state, never an activation
// intent or domain operation. It carries the exact decision bytes across runs.
type ProgressCheckpoint struct {
	Version int
	Stage   string
	Step    *StepInput `json:",omitempty"`
	Poll    ProgressPoll
	Wait    *SchedulingWait `json:",omitempty"`
}
type ProgressPoll struct {
	Backoff      int
	UnknownCount int
	Phase        string
	Deadline     time.Time
	StartedAt    time.Time
	Operation    string `json:",omitempty"`
}

func (c ProgressCheckpoint) Validate(a Activation) error {
	if c.Wait != nil && (c.Wait.Origin.IsZero() || c.Wait.Deadline.IsZero() || !c.Wait.Origin.Before(c.Wait.Deadline)) {
		return core.ErrInvalid
	}
	if c.Version != 1 || (c.Stage != "dispatch" && c.Stage != "decide") || c.Poll.Backoff < 0 || c.Poll.Backoff > 3 || c.Poll.UnknownCount < 0 || c.Poll.UnknownCount >= 8 {
		return core.ErrInvalid
	}
	if c.Poll.Deadline.IsZero() {
		if c.Poll.Backoff != 0 || c.Poll.UnknownCount != 0 || c.Poll.Phase != "" || c.Poll.Operation != "" || !c.Poll.StartedAt.IsZero() {
			return core.ErrInvalid
		}
	} else {
		p := runtimewire.Progress{Version: 1, State: runtimewire.Unknown, Phase: c.Poll.Phase, Deadline: c.Poll.Deadline, StartedAt: c.Poll.StartedAt}
		if p.Validate() != nil {
			return core.ErrInvalid
		}
	}
	if c.Stage == "dispatch" {
		if c.Step != nil {
			return core.ErrInvalid
		}
		return nil
	}
	if c.Step == nil {
		return core.ErrInvalid
	}
	in := c.Step.Input
	if c.Step.StateBytes != nil {
		in.State = c.Step.StateBytes
	}
	if c.Step.EventBytes != nil {
		in.Event.Data = c.Step.EventBytes
	}
	if in.Validate() != nil || in.Scope != a.Scope || in.AgentID != a.AgentID || in.ActivationGeneration != a.Generation || in.ActivationID != a.ID() || in.CellID != a.CellID || in.RoutingGeneration != a.RoutingGeneration {
		return core.ErrInvalid
	}
	return nil
}
