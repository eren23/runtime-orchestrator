package execution

import (
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"time"
)

// AgentActivationScheduled separates successful local scheduling waits from
// provider observations. The original grant and phase clocks never restart.
func AgentActivationScheduled(ctx workflow.Context, in Activation, cp *ProgressCheckpoint) error {
	if err := in.Validate(); err != nil {
		return err
	}
	// Scheduling version 1 binds the control and execution queues. A version 0 intent has no such contract.
	if in.SchedulingVersion != 1 {
		return core.ErrConflict
	}
	if cp == nil {
		cp = &ProgressCheckpoint{Version: 1, Stage: "dispatch"}
	}
	if err := cp.Validate(in); err != nil {
		return err
	}
	// Each activity outlasts an outage of the database or of all workers for five minutes. A refusal ends it at once.
	options := workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second, ScheduleToCloseTimeout: 5 * time.Minute, RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumInterval: 5 * time.Second}}
	control := workflow.WithActivityOptions(ctx, options)
	options.TaskQueue = capacity.ExecutionQueue(in.CellID)
	execution := workflow.WithActivityOptions(ctx, options)
	fail := func(err error) error {
		var can *workflow.ContinueAsNewError
		if errors.As(err, &can) {
			return err
		}
		cleanup := blockContext(control)
		_ = workflow.ExecuteActivity(cleanup, "ExecutionBlock", in).Get(cleanup, nil)
		return err
	}
	observations := 0
	for decisions := 0; decisions < 16; decisions++ {
		if cp.Stage == "dispatch" {
			if err := pollScheduled(execution, "ExecutionDispatchScheduled", in, in, cp, &observations); err != nil {
				return fail(err)
			}
			cp.Poll = ProgressPoll{}
			cp.Wait = nil
			var next Next
			if err := workflow.ExecuteActivity(control, "ExecutionNext", in).Get(control, &next); err != nil {
				return fail(err)
			}
			if next.Closed {
				return nil
			}
			if next.Pending {
				if err := workflow.Sleep(ctx, time.Second); err != nil {
					return fail(err)
				}
				continue
			}
			cp.Stage = "decide"
			cp.Step = &StepInput{Input: next.Input, StateBytes: next.StateBytes, EventBytes: next.EventBytes}
		}
		if err := pollScheduled(execution, "ExecutionDecideScheduled", ProgressStepInput{Activation: in, Step: *cp.Step}, in, cp, &observations); err != nil {
			return fail(err)
		}
		cp = &ProgressCheckpoint{Version: 1, Stage: "dispatch"}
	}
	return workflow.NewContinueAsNewError(ctx, AgentActivationScheduled, in, (*ProgressCheckpoint)(nil))
}
func pollScheduled(ctx workflow.Context, name string, arg any, a Activation, cp *ProgressCheckpoint, observations *int) error {
	waitForProgress, waitForReady := false, false
	if name == "ExecutionDecideScheduled" && workflow.GetVersion(ctx, "scheduled-step-bounded-poll", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
		in := arg.(ProgressStepInput)
		in.WaitForProgress = true
		arg = in
		waitForProgress = true
		waitForReady = workflow.GetVersion(ctx, "scheduled-step-ready-poll", workflow.DefaultVersion, 1) != workflow.DefaultVersion
	}
	for {
		if *observations >= 128 {
			return workflow.NewContinueAsNewError(ctx, AgentActivationScheduled, a, cp)
		}
		var result ScheduledResult
		asked := workflow.Now(ctx)
		if err := workflow.ExecuteActivity(ctx, name, arg).Get(ctx, &result); err != nil {
			return err
		}
		*observations++
		if result.Busy != nil {
			if err := waitForCapacity(ctx, cp, *result.Busy, asked); err != nil {
				return err
			}
			continue
		}
		p := result.Progress
		if err := p.Validate(); err != nil {
			return err
		}
		if p.State == runtimewire.Completed {
			cp.Wait = nil
			return nil
		}
		if p.State == runtimewire.Failed {
			cp.Wait = nil
			return temporal.NewNonRetryableApplicationError("operation failed; ownership held", "progress_failed", nil)
		}
		saved := &cp.Poll
		// cp.Poll is empty at the start of each decision and goes with a continue-as-new.
		first := saved.Phase != "execution"
		if !saved.Deadline.IsZero() {
			same := p.Phase == saved.Phase
			if cp.Stage == "dispatch" && (p.Phase == "" || p.Phase == "gateway") && (saved.Phase == "" || saved.Phase == "gateway") {
				same = true
			}
			if same {
				if !p.Deadline.Equal(saved.Deadline) || !p.StartedAt.Equal(saved.StartedAt) {
					// Only the next call of the decision has a different deadline. A history from before the marker ends
					// here also for the next call.
					if cp.Stage != "dispatch" || p.Operation == "" || p.Operation == saved.Operation || workflow.GetVersion(ctx, "scheduled-dispatch-next-call", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
						return core.ErrConflict
					}
					*saved = ProgressPoll{}
				}
			} else if saved.Phase != "provisioning" || p.Phase != "execution" || p.StartedAt.IsZero() || !p.StartedAt.Before(saved.Deadline) {
				return core.ErrConflict
			}
		}
		// A valid admitted observation ends this capacity-denial episode.
		// The provider checkpoint continues unchanged across later denials.
		cp.Wait = nil
		saved.Deadline = p.Deadline
		saved.Phase = p.Phase
		saved.StartedAt = p.StartedAt
		saved.Operation = p.Operation
		if p.State == runtimewire.Unknown {
			saved.UnknownCount++
			if saved.UnknownCount >= 8 {
				return temporal.NewNonRetryableApplicationError("unknown outcome; ownership held", "progress_unknown", nil)
			}
		}
		remaining := saved.Deadline.Sub(workflow.Now(ctx))
		if remaining <= 0 {
			if lateResult(ctx, cp, asked, saved.Deadline) {
				continue
			}
			return temporal.NewNonRetryableApplicationError("operation deadline; ownership held", "progress_deadline", nil)
		}
		// Old histories skipped this timer after a full wait for readiness.
		if result.Waited && waitForReady && p.State == runtimewire.Provisioning && workflow.GetVersion(ctx, "scheduled-step-ready-notify", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
			continue
		}
		// Old histories with reply merge skipped only the first timer for each decision.
		if result.ReplyMerge && waitForProgress && first && p.State == runtimewire.Running && p.Phase == "execution" && workflow.GetVersion(ctx, "scheduled-step-reply-merge", workflow.DefaultVersion, 1) != workflow.DefaultVersion {
			continue
		}
		delay := 5 * time.Second
		if saved.Backoff < 3 {
			delay = time.Second * time.Duration(1<<saved.Backoff)
			saved.Backoff++
		}
		if (waitForProgress && p.State == runtimewire.Running && p.Phase == "execution") || (waitForReady && p.State == runtimewire.Provisioning && p.Phase == "provisioning") {
			delay = 250 * time.Millisecond
		}
		// A wait that ends on the deadline leaves only one look. In the execution phase, look again at half of the
		// remaining time while 200 ms or more remain.
		if delay >= remaining {
			delay = remaining
			if saved.Phase == "execution" && remaining >= 200*time.Millisecond {
				delay = remaining / 2
			}
		}
		if err := workflow.Sleep(ctx, delay); err != nil {
			return err
		}
	}
}

// lateResult says that the deadline passed after the question, so the result is old. This happens when a worker dies
// after its activity: the next worker gets the workflow 10 s later. The store ends each call at its deadline, and the
// sandbox of a step keeps the result of its code. One more look thus finds the end. A history from before the marker ends here.
func lateResult(ctx workflow.Context, cp *ProgressCheckpoint, asked, deadline time.Time) bool {
	marker := "scheduled-dispatch-next-call"
	if cp.Stage != "dispatch" {
		marker = "scheduled-step-late-look"
	}
	return asked.Before(deadline) && workflow.GetVersion(ctx, marker, workflow.DefaultVersion, 1) != workflow.DefaultVersion
}
func waitForCapacity(ctx workflow.Context, cp *ProgressCheckpoint, busy SchedulingWait, asked time.Time) error {
	now := workflow.Now(ctx)
	if busy.Deadline.IsZero() {
		return core.ErrInvalid
	}
	if cp.Wait == nil {
		cp.Wait = &SchedulingWait{Origin: now, Deadline: busy.Deadline}
	} else if busy.Deadline.Before(cp.Wait.Deadline) {
		cp.Wait.Deadline = busy.Deadline
	}
	if !cp.Poll.Deadline.IsZero() && cp.Poll.Deadline.Before(cp.Wait.Deadline) {
		cp.Wait.Deadline = cp.Poll.Deadline
	}
	remaining := cp.Wait.Deadline.Sub(now)
	if remaining <= 0 {
		// The call of the last observation can be over. The store gives the deadline of the next action then.
		if lateResult(ctx, cp, asked, busy.Deadline) {
			cp.Wait, cp.Poll = nil, ProgressPoll{}
			return nil
		}
		return temporal.NewNonRetryableApplicationError("scheduling grant expired; ownership held", "scheduling_deadline", nil)
	}
	delay := time.Second
	if delay > remaining {
		delay = remaining
	}
	return workflow.Sleep(ctx, delay)
}
