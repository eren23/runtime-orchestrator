package execution

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/stretchr/testify/mock"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestSchedulingBusyRolloverRetainsOriginAndOperationBudget(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	a := progressActivation()
	a.SchedulingVersion = 1
	a.Seal()
	origin := e.Now()
	deadline := origin.Add(20 * time.Minute)
	calls := 0
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(func(context.Context, Activation) (ScheduledResult, error) {
		calls++
		return ScheduledResult{Busy: &SchedulingWait{Deadline: deadline}}, nil
	})
	e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
	var can *workflow.ContinueAsNewError
	if !errors.As(e.GetWorkflowError(), &can) {
		t.Fatal(e.GetWorkflowError())
	}
	var actual Activation
	var cp ProgressCheckpoint
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &actual, &cp); err != nil {
		t.Fatal(err)
	}
	if calls != 128 || actual != a || cp.Wait == nil || !cp.Wait.Origin.Equal(origin) || !cp.Wait.Deadline.Equal(deadline) || cp.Poll.UnknownCount != 0 || !cp.Poll.Deadline.IsZero() {
		t.Fatal("capacity wait changed operation budget/origin", calls, cp)
	}
	resumed := suite.NewTestWorkflowEnvironment()
	resumed.RegisterActivity(&Activities{})
	resumed.SetStartTime(e.Now())
	resumed.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(ScheduledResult{Busy: &SchedulingWait{Deadline: deadline.Add(time.Hour)}}, nil)
	resumed.ExecuteWorkflow(AgentActivationScheduled, a, &cp)
	if !errors.As(resumed.GetWorkflowError(), &can) {
		t.Fatal(resumed.GetWorkflowError())
	}
	if err := converter.GetDefaultDataConverter().FromPayloads(can.Input, &actual, &cp); err != nil {
		t.Fatal(err)
	}
	if !cp.Wait.Origin.Equal(origin) || !cp.Wait.Deadline.Equal(deadline) {
		t.Fatal("rollover refreshed original scheduling grant", cp)
	}
}

// Admitted observations end an uninterrupted capacity-denial episode. A later
// episode must use the accepted current phase without resetting provider state.
func TestSchedulingEpisodeEndsOnAdmittedPhaseAndUnknownObservation(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	a := progressActivation()
	origin := e.Now()
	provision := origin.Add(2 * time.Second)
	executionDeadline := origin.Add(15 * time.Second)
	executionStart := origin.Add(time.Second)
	results := []ScheduledResult{
		{Busy: &SchedulingWait{Deadline: provision}},
		{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "provisioning", Deadline: provision}},
		{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: executionStart, Deadline: executionDeadline}},
		{Busy: &SchedulingWait{Deadline: executionDeadline}},
		{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Unknown, Phase: "execution", StartedAt: executionStart, Deadline: executionDeadline}},
		{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed}},
	}
	calls := 0
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(func(context.Context, Activation) (ScheduledResult, error) {
		r := results[calls]
		calls++
		return r, nil
	})
	e.ExecuteWorkflow(func(ctx workflow.Context) (ProgressCheckpoint, error) {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
		cp := ProgressCheckpoint{Version: 1, Stage: "decide"}
		observations := 0
		err := pollScheduled(ctx, "ExecutionDispatchScheduled", a, a, &cp, &observations)
		return cp, err
	})
	if err := e.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var cp ProgressCheckpoint
	if err := e.GetWorkflowResult(&cp); err != nil {
		t.Fatal(err)
	}
	if calls != len(results) || cp.Wait != nil || cp.Poll.UnknownCount != 1 || cp.Poll.Phase != "execution" || !cp.Poll.Deadline.Equal(executionDeadline) || !cp.Poll.StartedAt.Equal(executionStart) {
		t.Fatal("episode reset changed provider checkpoint", calls, cp)
	}
}

func TestAdmittedUnknownEndsCapacityEpisodeBeforeRollover(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	a := progressActivation()
	origin := e.Now()
	deadline := origin.Add(15 * time.Second)
	calls := 0
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(func(context.Context, Activation) (ScheduledResult, error) {
		calls++
		if calls == 1 {
			return ScheduledResult{Busy: &SchedulingWait{Deadline: deadline}}, nil
		}
		return ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Unknown, Phase: "execution", StartedAt: origin, Deadline: deadline}}, nil
	})
	e.ExecuteWorkflow(func(ctx workflow.Context) (ProgressCheckpoint, error) {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
		cp := ProgressCheckpoint{Version: 1, Stage: "decide", Poll: ProgressPoll{Phase: "execution", StartedAt: origin, Deadline: deadline, UnknownCount: 2}}
		observations := 126
		err := pollScheduled(ctx, "ExecutionDispatchScheduled", a, a, &cp, &observations)
		var continuation *workflow.ContinueAsNewError
		if !errors.As(err, &continuation) {
			return cp, errors.New("expected bounded continuation")
		}
		return cp, nil
	})
	if err := e.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	var cp ProgressCheckpoint
	if err := e.GetWorkflowResult(&cp); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || cp.Wait != nil || cp.Poll.UnknownCount != 3 || !cp.Poll.Deadline.Equal(deadline) || !cp.Poll.StartedAt.Equal(origin) {
		t.Fatal("admitted unknown retained wait or reset provider state", cp)
	}
}

// A database outage can last longer than the budget of the step that failed. The block step must last longer
// too. If not, the workflow ends with no block, and the agent later gets the reason workflow_terminal.
func TestBlockOutlastsProgressionBudget(t *testing.T) {
	outage := errors.New("database down")
	scheduled := progressActivation()
	scheduled.SchedulingVersion = 1
	scheduled.Seal()
	for _, c := range []struct {
		dispatch string
		run      func(*testsuite.TestWorkflowEnvironment)
	}{
		{"ExecutionDispatchScheduled", func(e *testsuite.TestWorkflowEnvironment) {
			e.ExecuteWorkflow(AgentActivationScheduled, scheduled, nil)
		}},
	} {
		t.Run(c.dispatch, func(t *testing.T) {
			var suite testsuite.WorkflowTestSuite
			e := suite.NewTestWorkflowEnvironment()
			e.RegisterActivity(&Activities{})
			dispatches, blocks := 0, 0
			var dispatch any = func(context.Context, Activation) (ScheduledResult, error) {
				dispatches++
				return ScheduledResult{}, outage
			}
			e.OnActivity(c.dispatch, mock.Anything, mock.Anything).Return(dispatch)
			e.OnActivity("ExecutionBlock", mock.Anything, mock.Anything).Return(func(context.Context, Activation) error {
				if blocks++; blocks <= 7 {
					return outage
				}
				return nil
			})
			c.run(e)
			err := e.GetWorkflowError()
			// With no limit of tries, the test environment ends the activity after 10.
			if dispatches != 10 {
				t.Fatal("the other steps have a limit of tries", dispatches)
			}
			if blocks != 8 || err == nil || !strings.Contains(err.Error(), outage.Error()) {
				t.Fatalf("the block did not outlast the outage: block calls=%d workflow error=%v", blocks, err)
			}
		})
	}
}

// A pod start uses the full backoff ladder. The store then admits a 2-second execution window. The fake
// store keeps the rule of the real one: at or after the deadline it reports Failed and does not look.
func TestShortExecutionWindowIsObservedBeforeItsDeadline(t *testing.T) {
	for _, loop := range []string{"scheduled"} {
		for _, mode := range []string{"result_at_1500ms", "no_result", "unknown"} {
			t.Run(loop+"/"+mode, func(t *testing.T) {
				var suite testsuite.WorkflowTestSuite
				e := suite.NewTestWorkflowEnvironment()
				e.RegisterActivity(&Activities{})
				a := progressActivation()
				origin := e.Now()
				deadline := origin.Add(2 * time.Second)
				calls, late := 0, 0
				observe := func() runtimewire.Progress {
					calls++
					p := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: origin, Deadline: deadline}
					if now := e.Now(); !now.Before(deadline) {
						late++
						p.State = runtimewire.Failed
					} else if mode == "unknown" {
						p.State = runtimewire.Unknown
					} else if mode == "result_at_1500ms" && now.Sub(origin) >= 1500*time.Millisecond {
						p.State = runtimewire.Completed
					}
					return p
				}
				e.OnActivity("ExecutionDispatchScheduled", mock.Anything, a).Return(func(context.Context, Activation) (ScheduledResult, error) {
					return ScheduledResult{Progress: observe()}, nil
				})
				e.ExecuteWorkflow(func(ctx workflow.Context) error {
					ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
					// The provisioning phase used four of the eight unknown observations.
					cp := ProgressCheckpoint{Version: 1, Stage: "decide", Poll: ProgressPoll{Backoff: 3, UnknownCount: 4, Phase: "provisioning", Deadline: origin.Add(time.Minute)}}
					observations := 0
					return pollScheduled(ctx, "ExecutionDispatchScheduled", a, a, &cp, &observations)
				})
				err := e.GetWorkflowError()
				switch mode {
				case "result_at_1500ms":
					if err != nil || late != 0 || !e.Now().Before(deadline) {
						t.Fatal("a result inside the window was not observed before the deadline", err, calls, late, e.Now().Sub(origin))
					}
				case "no_result":
					if err == nil || !strings.Contains(err.Error(), "progress_failed") || late != 1 || !e.Now().Equal(deadline) {
						t.Fatal("the original deadline did not end the window exactly one time", err, calls, late, e.Now().Sub(origin))
					}
				case "unknown":
					// The faster cadence does not get a new budget. The fourth unknown observation of this window is the eighth.
					if err == nil || !strings.Contains(err.Error(), "progress_unknown") || calls != 4 || late != 0 {
						t.Fatal("the unknown budget of the poll was reset or passed", err, calls, late, e.Now().Sub(origin))
					}
				}
				if calls > 8 {
					t.Fatal("the short window is not bounded", calls)
				}
			})
		}
	}
}

// The code before the halved wait wrote one timer of the full 2 seconds into the history. The loops of today
// ask for 1 second at that place. The history must replay, because the timer keeps its place and its ID.
// The control history has a timer ID that the loops do not make. The replayer must refuse it.
func TestClippedTimerHistoryReplaysWithHalvedWait(t *testing.T) {
	origin := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	deadline := origin.Add(2 * time.Second)
	running := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: origin, Deadline: deadline}
	failed := running
	failed.State = runtimewire.Failed
	a := progressActivation()
	queue := &taskqueuepb.TaskQueue{Name: "q"}
	for _, c := range []struct {
		activity string
		result   func(runtimewire.Progress) any
		poll     func(workflow.Context, *ProgressCheckpoint, *int) error
	}{
		{"ExecutionDispatchScheduled", func(p runtimewire.Progress) any { return ScheduledResult{Progress: p} }, func(ctx workflow.Context, cp *ProgressCheckpoint, n *int) error {
			return pollScheduled(ctx, "ExecutionDispatchScheduled", a, a, cp, n)
		}},
	} {
		for _, timerID := range []string{"11", "not-from-the-loop"} {
			var events []*historypb.HistoryEvent
			add := func(at time.Time, kind enumspb.EventType, e *historypb.HistoryEvent) int64 {
				e.EventId, e.EventTime, e.EventType = int64(len(events)+1), timestamppb.New(at), kind
				events = append(events, e)
				return e.EventId
			}
			task := func(at time.Time) int64 {
				scheduled := add(at, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{TaskQueue: queue}}})
				started := add(at, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{ScheduledEventId: scheduled}}})
				return add(at, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{ScheduledEventId: scheduled, StartedEventId: started}}})
			}
			observe := func(at time.Time, p runtimewire.Progress) {
				result, err := converter.GetDefaultDataConverter().ToPayloads(c.result(p))
				if err != nil {
					t.Fatal(err)
				}
				done := task(at)
				scheduled := add(at, enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{ActivityId: strconv.Itoa(len(events) + 1), ActivityType: &commonpb.ActivityType{Name: c.activity}, TaskQueue: queue, WorkflowTaskCompletedEventId: done}}})
				started := add(at, enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: scheduled}}})
				add(at, enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: scheduled, StartedEventId: started, Result: result}}})
			}
			add(origin, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{WorkflowType: &commonpb.WorkflowType{Name: "poll"}, TaskQueue: queue}}})
			observe(origin, running)
			done := task(origin)
			timer := add(origin, enumspb.EVENT_TYPE_TIMER_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{TimerId: timerID, StartToFireTimeout: durationpb.New(2 * time.Second), WorkflowTaskCompletedEventId: done}}})
			add(deadline, enumspb.EVENT_TYPE_TIMER_FIRED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{TimerId: timerID, StartedEventId: timer}}})
			observe(deadline, failed)
			done = task(deadline)
			add(deadline, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes: &historypb.WorkflowExecutionFailedEventAttributes{WorkflowTaskCompletedEventId: done}}})
			replayer := worker.NewWorkflowReplayer()
			replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
				ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Second})
				cp := ProgressCheckpoint{Version: 1, Stage: "decide", Poll: ProgressPoll{Backoff: 3, Phase: "provisioning", Deadline: origin.Add(time.Minute)}}
				observations := 0
				return c.poll(ctx, &cp, &observations)
			}, workflow.RegisterOptions{Name: "poll"})
			err := replayer.ReplayWorkflowHistory(nil, &historypb.History{Events: events})
			if (err == nil) != (timerID == "11") {
				t.Fatal("replay of the clipped timer", c.activity, timerID, err)
			}
		}
	}
}

// A Temporal client can start AgentActivationScheduled directly. An activation of scheduling version 0 has no queue
// contract, so the workflow refuses it before an activity, also when its memo has the activation.
func TestScheduledWorkflowRefusesSchedulingVersionZero(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	a := progressActivation()
	calls := 0
	count := func(context.Context, Activation) (ScheduledResult, error) { calls++; return ScheduledResult{}, nil }
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, mock.Anything).Return(count)
	e.OnActivity("ExecutionBlock", mock.Anything, mock.Anything).Return(func(context.Context, Activation) error { calls++; return nil })
	e.SetMemoOnStart(map[string]any{"orchestrator.activation.v1": a})
	e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
	if err := e.GetWorkflowError(); err == nil || !strings.Contains(err.Error(), "conflict") || calls != 0 {
		t.Fatal("scheduling version 0 ran", err, calls)
	}
}
