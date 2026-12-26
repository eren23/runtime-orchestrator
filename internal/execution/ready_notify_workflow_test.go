package execution

import (
	"context"
	"strconv"
	"testing"
	"time"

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
)

// readyWaitWorkflow runs the decide poll on three provisioning results and then a result. It gives the workflow time.
func readyWaitWorkflow(t *testing.T, waited bool, version *workflow.Version) time.Duration {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.RegisterActivity(&Activities{})
	if version != nil {
		e.OnGetVersion("scheduled-step-ready-notify", workflow.DefaultVersion, 1).Return(*version)
	}
	a := progressActivation()
	origin := e.Now()
	calls := 0
	e.OnActivity("ExecutionDecideScheduled", mock.Anything, mock.Anything).Return(func(context.Context, ProgressStepInput) (ScheduledResult, error) {
		calls++
		if calls <= 3 {
			return ScheduledResult{Waited: waited, Progress: runtimewire.Progress{Version: 1, State: runtimewire.Provisioning, Phase: "provisioning", Deadline: origin.Add(60 * time.Second)}}, nil
		}
		return ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed}}, nil
	})
	e.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		cp := ProgressCheckpoint{Version: 1, Stage: "decide"}
		observations := 0
		return pollScheduled(ctx, "ExecutionDecideScheduled", scheduledProgressInput(), a, &cp, &observations)
	})
	if err := e.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	if calls != 4 {
		t.Fatal("the workflow did not read four times", calls)
	}
	return e.Now().Sub(origin)
}

// Intent: after a full ready wait of the activity, the next activity starts at once. The 250 ms Temporal timer fired
// about 0.74 s late in two measurements on a cloud host (2026-11-27 and 2026-11-28).
// Witness: the workflow clock, which only a timer moves. Verdict: no timer after a Waited result. Each other
// provisioning result keeps the 250 ms timer, and a history from before this change keeps it too.
func TestScheduledPollStartsTheNextActivityAtOnceAfterAFullReadyWait(t *testing.T) {
	if d := readyWaitWorkflow(t, true, nil); d != 0 {
		t.Fatal("the workflow slept after a full ready wait", d)
	}
	if d := readyWaitWorkflow(t, false, nil); d != 750*time.Millisecond {
		t.Fatal("the workflow changed the timer of a result with no full wait", d)
	}
	old := workflow.DefaultVersion
	if d := readyWaitWorkflow(t, true, &old); d != 750*time.Millisecond {
		t.Fatal("the default version changed the old provisioning timer", d)
	}
}

// readyNotifyHistory is the history of one decide poll: a Waited provisioning result, then a completed result.
// With timer, an old workflow worker answered the Waited result with the 250 ms timer. That is a rolling deploy, with a
// new execution role and an old workflow worker. With no timer, a new workflow worker recorded the marker
// scheduled-step-ready-notify and started the next activity at once. The markers are real version markers.
func readyNotifyHistory(t *testing.T, timer bool) *historypb.History {
	origin := time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)
	queue := &taskqueuepb.TaskQueue{Name: "q"}
	dc := converter.GetDefaultDataConverter()
	var events []*historypb.HistoryEvent
	add := func(kind enumspb.EventType, e *historypb.HistoryEvent) int64 {
		e.EventId, e.EventTime, e.EventType = int64(len(events)+1), timestamppb.New(origin), kind
		events = append(events, e)
		return e.EventId
	}
	task := func() int64 {
		s := add(enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes: &historypb.WorkflowTaskScheduledEventAttributes{TaskQueue: queue}}})
		st := add(enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes: &historypb.WorkflowTaskStartedEventAttributes{ScheduledEventId: s}}})
		return add(enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &historypb.WorkflowTaskCompletedEventAttributes{ScheduledEventId: s, StartedEventId: st}}})
	}
	payloads := func(v any) *commonpb.Payloads {
		p, e := dc.ToPayloads(v)
		if e != nil {
			t.Fatal(e)
		}
		return p
	}
	// version-search-attribute-updated=false: the history needs no upsert event for the marker.
	marker := func(done int64, change string) {
		add(enumspb.EVENT_TYPE_MARKER_RECORDED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{MarkerName: "Version", Details: map[string]*commonpb.Payloads{"change-id": payloads(change), "version": payloads(workflow.Version(1)), "version-search-attribute-updated": payloads(false)}, WorkflowTaskCompletedEventId: done}}})
	}
	activity := func(done int64, r ScheduledResult) {
		s := add(enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{ActivityId: strconv.Itoa(len(events) + 1), ActivityType: &commonpb.ActivityType{Name: "ExecutionDecideScheduled"}, TaskQueue: queue, WorkflowTaskCompletedEventId: done}}})
		st := add(enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: s}}})
		add(enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: s, StartedEventId: st, Result: payloads(r)}}})
	}
	add(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{WorkflowType: &commonpb.WorkflowType{Name: "poll"}, TaskQueue: queue}}})
	done := task()
	marker(done, "scheduled-step-bounded-poll")
	marker(done, "scheduled-step-ready-poll")
	activity(done, ScheduledResult{Waited: true, Progress: runtimewire.Progress{Version: 1, State: runtimewire.Provisioning, Phase: "provisioning", Deadline: origin.Add(60 * time.Second)}})
	done = task()
	if timer {
		id := add(enumspb.EVENT_TYPE_TIMER_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{TimerId: strconv.Itoa(len(events) + 1), StartToFireTimeout: durationpb.New(250 * time.Millisecond), WorkflowTaskCompletedEventId: done}}})
		add(enumspb.EVENT_TYPE_TIMER_FIRED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{TimerId: strconv.Itoa(int(id)), StartedEventId: id}}})
		done = task()
	} else {
		marker(done, "scheduled-step-ready-notify")
	}
	activity(done, ScheduledResult{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed}})
	done = task()
	add(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: done}}})
	return &historypb.History{Events: events}
}

// Intent: the new workflow code replays each history that a rolling deploy can write.
// Preconditions: histories with real version markers (no mocked GetVersion). Action: replay on pollScheduled.
// Witness: the Temporal replayer, which fails on each command that the history does not have.
// Verdict: the timer history of an old workflow worker replays (GetVersion gives DefaultVersion and the timer stays),
// and the marker history of a new workflow worker replays with no timer.
func TestReadyNotifyHistoriesOfARollingDeployReplay(t *testing.T) {
	for _, timer := range []bool{true, false} {
		r := worker.NewWorkflowReplayer()
		r.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
			ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
			cp := ProgressCheckpoint{Version: 1, Stage: "decide"}
			observations := 0
			return pollScheduled(ctx, "ExecutionDecideScheduled", scheduledProgressInput(), progressActivation(), &cp, &observations)
		}, workflow.RegisterOptions{Name: "poll"})
		if err := r.ReplayWorkflowHistory(nil, readyNotifyHistory(t, timer)); err != nil {
			t.Fatal("the history did not replay, timer", timer, err)
		}
	}
}
