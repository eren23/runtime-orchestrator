package execution

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/stretchr/testify/mock"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

func TestScheduledPollSeesEndOfStepWithinHalfSecond(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	a := progressActivation()
	origin := e.Now()
	readyAt := origin.Add(3100 * time.Millisecond)
	calls := 0
	observe := func(context.Context, ProgressStepInput) (ScheduledResult, error) {
		calls++
		p := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: origin, Deadline: origin.Add(15 * time.Second)}
		if !e.Now().Before(readyAt) {
			p.State = runtimewire.Completed
		}
		return ScheduledResult{Progress: p}, nil
	}
	// Model two bounded activity waits. Only the clock decides when the step ends.
	e.OnActivity("ExecutionDecideScheduled", mock.Anything, mock.Anything).Return(observe).After(2 * time.Second).Once()
	e.OnActivity("ExecutionDecideScheduled", mock.Anything, mock.Anything).Return(observe).After(time.Second).Once()
	e.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		cp := ProgressCheckpoint{Version: 1, Stage: "decide"}
		observations := 0
		return pollScheduled(ctx, "ExecutionDecideScheduled", ProgressStepInput{Activation: a}, a, &cp, &observations)
	})
	if err := e.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	elapsed := e.Now().Sub(origin)
	if !e.Now().Before(origin.Add(3600*time.Millisecond)) || e.Now().Sub(readyAt) > 500*time.Millisecond {
		t.Fatalf("step ended at 3.1s but poll finished at %s after %d activities", elapsed, calls)
	}
	if calls != 2 {
		t.Fatalf("expected two bounded activities, got %d", calls)
	}
	e.AssertExpectations(t)
}

type scheduledProgressStore struct {
	RuntimeStore
	observe  func() (runtimewire.Progress, error)
	reads    int
	recorded int
}

func (s *scheduledProgressStore) ReadDecision(context.Context, program.Input) (program.Output, bool, error) {
	return program.Output{}, false, nil
}
func (s *scheduledProgressStore) DispatchActionProgress(context.Context, Activation) (runtimewire.Progress, error) {
	panic("decision poll called dispatch")
}
func (s *scheduledProgressStore) RemoteStepProgress(context.Context, Activation, program.Input) (program.Output, runtimewire.Progress, error) {
	s.reads++
	p, err := s.observe()
	return program.Output{State: []byte(`{}`)}, p, err
}
func (s *scheduledProgressStore) RecordDecision(_ context.Context, _ program.Input, out program.Output) (program.Output, error) {
	s.recorded++
	return out, nil
}

func scheduledProgressInput() ProgressStepInput {
	a := progressActivation()
	p := program.Script{Version: "oci-step/v1"}
	in := program.Input{Version: 1, Scope: a.Scope, AgentID: a.AgentID, ActivationID: a.ID(), ActivationGeneration: a.Generation, DecisionID: program.DecisionID(a.ID(), 0), ProgramVersion: p.Version, ProgramDigest: p.Digest(), Program: &p, State: []byte(`{}`), Event: program.Event{ID: "e", Kind: "input", Data: []byte(`{}`)}, PolicyRevision: 1, CellID: a.CellID, RoutingGeneration: a.RoutingGeneration}
	return ProgressStepInput{Activation: a, Step: StepInput{Input: in}, WaitForProgress: true}
}

func TestScheduledActivityBoundsReadsAndReturnsFinalResult(t *testing.T) {
	origin := time.Now()
	p := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: origin, Deadline: origin.Add(15 * time.Second)}
	s := &scheduledProgressStore{}
	s.observe = func() (runtimewire.Progress, error) {
		if time.Since(origin) >= 4*time.Second {
			p.State = runtimewire.Completed
		}
		return p, nil
	}
	a := &Activities{Store: s}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	calls := 0
	for {
		before := s.reads
		result, err := a.ExecutionDecideScheduled(ctx, scheduledProgressInput())
		calls++
		if err != nil {
			t.Fatal(err)
		}
		if s.reads-before > 9 {
			t.Fatal("activity exceeded nine reads", s.reads-before)
		}
		if result.Progress.State == runtimewire.Completed {
			break
		}
		select {
		case <-time.After(250 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if elapsed := time.Since(origin); elapsed > 4500*time.Millisecond || calls != 2 || s.reads != 10 || s.recorded != 1 {
		t.Fatal("four-second step exceeded its latency or load bound", elapsed, calls, s.reads, s.recorded)
	}
	t.Logf("four-second step: activities=%d progress reads=%d", calls, s.reads)
}

func TestScheduledActivitySharesPermitBetweenReadsAndYieldsWhenRetryIsFull(t *testing.T) {
	for _, mode := range []string{"second_activity", "retry_full"} {
		t.Run(mode, func(t *testing.T) {
			gate := capacity.NewGate(2, 1)
			in := scheduledProgressInput()
			origin := time.Now()
			running := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: origin, Deadline: origin.Add(15 * time.Second)}
			entered := make(chan struct{})
			s := &scheduledProgressStore{}
			s.observe = func() (runtimewire.Progress, error) {
				if release, ok := gate.Try(in.Activation.Scope.OrganizationID); ok {
					release()
					t.Error("progress read did not hold the tenant permit")
				}
				if s.reads == 1 {
					close(entered)
					return running, nil
				}
				p := running
				p.State = runtimewire.Completed
				return p, nil
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			finished := make(chan struct{})
			var result ScheduledResult
			var err error
			go func() {
				defer close(finished)
				result, err = (&Activities{Store: s, Gate: gate}).ExecutionDecideScheduled(ctx, in)
			}()
			t.Cleanup(func() {
				cancel()
				select {
				case <-finished:
				case <-time.After(time.Second):
					t.Error("waiting activity did not stop during cleanup")
				}
			})
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("first progress read did not start")
			}
			// Acquire independently after the first read. The old loop holds this slot for two seconds.
			deadline := time.NewTimer(200 * time.Millisecond)
			defer deadline.Stop()
			tick := time.NewTicker(time.Millisecond)
			defer tick.Stop()
			var hold func()
			for hold == nil {
				if release, ok := gate.Try(in.Activation.Scope.OrganizationID); ok {
					hold = release
					break
				}
				select {
				case <-tick.C:
				case <-deadline.C:
					t.Fatal("activity held the tenant permit between reads")
				}
			}
			defer hold()
			if mode == "second_activity" {
				hold()
				second := &scheduledProgressStore{observe: func() (runtimewire.Progress, error) {
					return runtimewire.Progress{Version: 1, State: runtimewire.Completed}, nil
				}}
				next := in
				next.Step.Input.DecisionID += "-second"
				p, e := (&Activities{Store: second, Gate: gate}).ExecutionDecideScheduled(ctx, next)
				if e != nil || p.Busy != nil || p.Progress.State != runtimewire.Completed || second.reads != 1 || second.recorded != 1 {
					t.Fatal("second activity could not use the permit during the first wait", p, e, second.reads, second.recorded)
				}
				select {
				case <-finished:
					t.Fatal("first activity finished before the independent activity")
				default:
				}
			}
			select {
			case <-finished:
			case <-time.After(1500 * time.Millisecond):
				t.Fatal("activity did not finish at its next gate retry")
			}
			if mode == "retry_full" {
				if err != nil || result.Busy != nil || result.Progress != running || s.reads != 1 || s.recorded != 0 {
					t.Fatal("full gate did not return the last Running observation", result, err, s.reads, s.recorded)
				}
				if release, ok := gate.Try(in.Activation.Scope.OrganizationID); ok {
					release()
					t.Fatal("activity cleanup released another caller's permit")
				}
			} else if err != nil || result.Progress.State != runtimewire.Completed || s.reads != 2 || s.recorded != 1 {
				t.Fatal("activity did not reacquire and finish its next read", result, err, s.reads, s.recorded)
			}
			hold()
			hold()
			release, ok := gate.Try(in.Activation.Scope.OrganizationID)
			if !ok {
				t.Fatal("completed activity leaked its permit")
			}
			defer release()
			if extra, ok := gate.Try(in.Activation.Scope.OrganizationID); ok {
				extra()
				t.Fatal("repeated release inflated the tenant allowance")
			}
		})
	}
}

func TestScheduledActivityReturnsUncertainAndLegacyObservationsWithoutWaiting(t *testing.T) {
	for _, state := range []runtimewire.ProgressState{runtimewire.Unknown, runtimewire.Provisioning, runtimewire.Failed, runtimewire.Completed, runtimewire.Running} {
		t.Run(string(state), func(t *testing.T) {
			now := time.Now()
			s := &scheduledProgressStore{observe: func() (runtimewire.Progress, error) {
				return runtimewire.Progress{Version: 1, State: state, Phase: "execution", StartedAt: now, Deadline: now.Add(15 * time.Second)}, nil
			}}
			in := scheduledProgressInput()
			if state == runtimewire.Running {
				in.WaitForProgress = false
			}
			result, err := (&Activities{Store: s}).ExecutionDecideScheduled(context.Background(), in)
			if err != nil || s.reads != 1 || result.Progress.State != state {
				t.Fatal(result, err, s.reads)
			}
		})
	}
}

func TestScheduledActivityRejectsChangedClockAndStopsOnCancellation(t *testing.T) {
	for _, mode := range []string{"changed_clock", "invalid_observation", "cancelled", "provider_error"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			now := time.Now()
			p := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: now, Deadline: now.Add(15 * time.Second)}
			s := &scheduledProgressStore{}
			s.observe = func() (runtimewire.Progress, error) {
				if mode == "cancelled" {
					cancel()
				}
				if s.reads > 1 {
					if mode == "provider_error" {
						return p, core.ErrDenied
					}
					if mode == "invalid_observation" {
						p.Version = 2
					}
					p.Deadline = p.Deadline.Add(-time.Second)
				}
				return p, nil
			}
			_, err := (&Activities{Store: s}).ExecutionDecideScheduled(ctx, scheduledProgressInput())
			if mode == "cancelled" {
				if !errors.Is(err, context.Canceled) || s.reads != 1 {
					t.Fatal(err, s.reads)
				}
			} else if err == nil || s.reads != 2 {
				t.Fatal("poll hid an error or clock change", err, s.reads)
			}
			if mode != "cancelled" {
				var application *temporal.ApplicationError
				if !errors.As(err, &application) || !application.NonRetryable() {
					t.Fatal("retry could adopt an invalid or changed phase clock", err)
				}
			}
			if s.recorded != 0 {
				t.Fatal("unfinished result recorded")
			}
		})
	}
}

func TestScheduledPollVersionKeepsOldDelaysAndActivityInput(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	e.OnGetVersion("scheduled-step-bounded-poll", workflow.DefaultVersion, 1).Return(workflow.DefaultVersion).Once()
	in := scheduledProgressInput()
	in.WaitForProgress = false
	origin := e.Now()
	calls := 0
	e.OnActivity("ExecutionDecideScheduled", mock.Anything, in).Return(func(context.Context, ProgressStepInput) (ScheduledResult, error) {
		calls++
		p := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: origin, Deadline: origin.Add(15 * time.Second)}
		if e.Now().Sub(origin) >= 12*time.Second {
			p.State = runtimewire.Completed
		}
		return ScheduledResult{Progress: p}, nil
	})
	e.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		cp := ProgressCheckpoint{Version: 1, Stage: "decide"}
		observations := 0
		return pollScheduled(ctx, "ExecutionDecideScheduled", in, in.Activation, &cp, &observations)
	})
	if err := e.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if calls != 5 || e.Now().Sub(origin) != 12*time.Second {
		t.Fatal("default version changed the old 1/2/4/5 waits", calls, e.Now().Sub(origin))
	}
	// The omitted flag preserves the recorded bytes of the old activity input.
	payload, err := converter.GetDefaultDataConverter().ToPayload(in)
	if err != nil || strings.Contains(string(payload.Data), "WaitForProgress") {
		t.Fatal("legacy payload contains the new flag", err)
	}
	e.AssertExpectations(t)
}

func TestScheduledActivityKeepsOriginalDeadlineAndHalvesRemainingWait(t *testing.T) {
	origin := time.Now()
	deadline := origin.Add(220 * time.Millisecond)
	s := &scheduledProgressStore{}
	var witnessed []time.Time
	s.observe = func() (runtimewire.Progress, error) {
		now := time.Now()
		witnessed = append(witnessed, now)
		p := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: origin, Deadline: deadline}
		if !now.Before(deadline) {
			p.State = runtimewire.Failed
		}
		return p, nil
	}
	result, err := (&Activities{Store: s}).ExecutionDecideScheduled(context.Background(), scheduledProgressInput())
	if err != nil || result.Progress.State != runtimewire.Failed || !result.Progress.Deadline.Equal(deadline) || len(witnessed) != 3 || !witnessed[1].Before(deadline) || time.Since(origin) > 500*time.Millisecond || s.recorded != 0 {
		t.Fatal("original deadline or half-remaining observation changed", result, err, witnessed)
	}
}

func TestScheduledPollKeepsUnknownLimitAndRolloverCheckpoint(t *testing.T) {
	for _, mode := range []string{"unknown", "rollover"} {
		t.Run(mode, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			e := suite.NewTestWorkflowEnvironment()
			e.RegisterActivity(&Activities{})
			in := scheduledProgressInput()
			origin := e.Now()
			p := runtimewire.Progress{Version: 1, State: runtimewire.Unknown, Phase: "execution", StartedAt: origin, Deadline: origin.Add(15 * time.Second)}
			if mode == "rollover" {
				p.State = runtimewire.Running
			}
			calls := 0
			e.OnActivity("ExecutionDecideScheduled", mock.Anything, in).Return(func(context.Context, ProgressStepInput) (ScheduledResult, error) {
				calls++
				return ScheduledResult{Progress: p}, nil
			})
			e.ExecuteWorkflow(func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
				cp := ProgressCheckpoint{Version: 1, Stage: "decide", Step: &in.Step, Poll: ProgressPoll{UnknownCount: 3}}
				observations := 0
				if mode == "rollover" {
					observations = 127
				}
				return pollScheduled(ctx, "ExecutionDecideScheduled", in, in.Activation, &cp, &observations)
			})
			if mode == "unknown" {
				if err := e.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "progress_unknown") || calls != 5 {
					t.Fatal("unknown allowance changed", err, calls)
				}
			} else {
				var can *workflow.ContinueAsNewError
				if !errors.As(e.GetWorkflowError(), &can) || calls != 1 {
					t.Fatal("128 observation bound changed", e.GetWorkflowError(), calls)
				}
				var a Activation
				var cp ProgressCheckpoint
				if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &a, &cp); err != nil || a != in.Activation || cp.Step == nil || cp.Step.Input.DecisionID != in.Step.Input.DecisionID || cp.Poll.UnknownCount != 3 || !cp.Poll.Deadline.Equal(p.Deadline) || !cp.Poll.StartedAt.Equal(p.StartedAt) {
					t.Fatal("rollover lost operation or budget", err, cp)
				}
			}
			e.AssertExpectations(t)
		})
	}
}

// Intent: an OCI step runs only on progress version 1. The activity refuses an OCI step of an activation on
// progress version 0 before a runtime call or a decision.
func TestScheduledDecideRefusesOCIOnProgressVersionZero(t *testing.T) {
	s := &scheduledProgressStore{}
	in := scheduledProgressInput()
	in.Activation.ProgressVersion = 0
	in.Activation.Seal()
	_, err := (&Activities{Store: s}).ExecutionDecideScheduled(context.Background(), in)
	if !errors.Is(err, core.ErrDenied) || s.reads != 0 || s.recorded != 0 {
		t.Fatal(err, s.reads, s.recorded)
	}
}
