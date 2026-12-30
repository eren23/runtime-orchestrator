package execution

import (
	"context"
	"reflect"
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

var mergeOrigin = time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)

// mergeResult is a result of the poll. A result in execution started at mergeOrigin. A completed result has no clock.
func mergeResult(state runtimewire.ProgressState, phase string, merge bool) ScheduledResult {
	p := runtimewire.Progress{Version: 1, State: state, Phase: phase, Deadline: mergeOrigin.Add(60 * time.Second)}
	if phase == "execution" {
		p.StartedAt, p.Deadline = mergeOrigin, mergeOrigin.Add(15*time.Second)
	}
	if state == runtimewire.Completed {
		p = runtimewire.Progress{Version: 1, State: state}
	}
	return ScheduledResult{Progress: p, ReplyMerge: merge}
}

var (
	mergeProvisioning = mergeResult(runtimewire.Provisioning, "provisioning", false)
	mergeRunning      = mergeResult(runtimewire.Running, "execution", true)
	mergeCompleted    = mergeResult(runtimewire.Completed, "", false)
)

// mergeReads runs pollScheduled from the checkpoint on the results. It gives the workflow clock at the start of each
// activity. Only a timer moves this clock.
func mergeReads(t *testing.T, cp ProgressCheckpoint, results ...ScheduledResult) []time.Duration {
	t.Helper()
	at, err := mergePoll(t, cp, results...)
	if err != nil {
		t.Fatal(err)
	}
	if len(at) != len(results) {
		t.Fatal("the workflow read", len(at), "of", len(results), "results")
	}
	return at
}

func mergePoll(t *testing.T, cp ProgressCheckpoint, results ...ScheduledResult) ([]time.Duration, error) {
	t.Helper()
	var suite testsuite.WorkflowTestSuite
	return mergePollIn(suite.NewTestWorkflowEnvironment(), cp, results...)
}

func mergePollIn(e *testsuite.TestWorkflowEnvironment, cp ProgressCheckpoint, results ...ScheduledResult) ([]time.Duration, error) {
	e.SetStartTime(mergeOrigin)
	e.RegisterActivity(&Activities{})
	var at []time.Duration
	next := func() (ScheduledResult, error) {
		at = append(at, e.Now().Sub(mergeOrigin))
		return results[len(at)-1], nil
	}
	name, arg := "ExecutionDecideScheduled", any(scheduledProgressInput())
	if cp.Stage == "dispatch" {
		name, arg = "ExecutionDispatchScheduled", progressActivation()
		e.OnActivity(name, mock.Anything, mock.Anything).Return(func(context.Context, Activation) (ScheduledResult, error) { return next() })
	} else {
		e.OnActivity(name, mock.Anything, mock.Anything).Return(func(context.Context, ProgressStepInput) (ScheduledResult, error) { return next() })
	}
	e.ExecuteWorkflow(func(ctx workflow.Context) error {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
		observations := 0
		return pollScheduled(ctx, name, arg, progressActivation(), &cp, &observations)
	})
	return at, e.GetWorkflowError()
}

func decideAt(ms ...int) []time.Duration {
	out := make([]time.Duration, len(ms))
	for i, m := range ms {
		out[i] = time.Duration(m) * time.Millisecond
	}
	return out
}

// Intent: after the first running result of a decision, the next read starts at once. The 250 ms timer after such a
// result fired about 0.74 s late in a measurement on a cloud host.
// Preconditions: the decide results provisioning, running in execution, completed.
// Witness: the workflow clock at the start of each read. Verdict: no timer after a running result with ReplyMerge.
// A running result with no ReplyMerge keeps the 250 ms timer, and the timer after the provisioning result stays.
func TestReplyMergeStartsTheNextReadAtOnceAfterTheFirstRunningResult(t *testing.T) {
	if at := mergeReads(t, ProgressCheckpoint{Version: 1, Stage: "decide"}, mergeProvisioning, mergeRunning, mergeCompleted); !reflect.DeepEqual(at, decideAt(0, 250, 250)) {
		t.Error("with ReplyMerge the reads came at", at)
	}
	off := mergeResult(runtimewire.Running, "execution", false)
	if at := mergeReads(t, ProgressCheckpoint{Version: 1, Stage: "decide"}, mergeProvisioning, off, mergeCompleted); !reflect.DeepEqual(at, decideAt(0, 250, 500)) {
		t.Error("with no ReplyMerge the reads came at", at)
	}
}

// Intent: the merge skips at most one timer for each decision. A long program pays the timer from its second window.
// Preconditions: each running result has ReplyMerge. A fresh decision (provisioning, running, running, completed), a
// decision on a claimed pool pod (running, running, completed), and a checkpoint that already has the execution phase
// (a continue-as-new after the first running result). Witness: the workflow clock at the start of each read.
// Verdict: a timer after each running result except the first of the decision.
func TestReplyMergeSkipsOneTimerForEachDecision(t *testing.T) {
	if at := mergeReads(t, ProgressCheckpoint{Version: 1, Stage: "decide"}, mergeProvisioning, mergeRunning, mergeRunning, mergeCompleted); !reflect.DeepEqual(at, decideAt(0, 250, 250, 500)) {
		t.Error("a fresh decision read at", at)
	}
	if at := mergeReads(t, ProgressCheckpoint{Version: 1, Stage: "decide"}, mergeRunning, mergeRunning, mergeCompleted); !reflect.DeepEqual(at, decideAt(0, 0, 250)) {
		t.Error("a pool decision read at", at)
	}
	p := mergeRunning.Progress
	rolled := ProgressCheckpoint{Version: 1, Stage: "decide", Poll: ProgressPoll{Phase: "execution", StartedAt: p.StartedAt, Deadline: p.Deadline}}
	if at := mergeReads(t, rolled, mergeRunning, mergeCompleted); !reflect.DeepEqual(at, decideAt(0, 250)) {
		t.Error("a decision after a continue-as-new read at", at)
	}
}

// Intent: each decision of one workflow run gets its own skip. A warm agent runs its steps as decisions of one run.
// Preconditions: AgentActivationScheduled with two decisions. Each decision has the decide results provisioning, running
// with ReplyMerge, and completed. Witness: the workflow clock at the start of each decide read.
// Verdict: in each decision the third read starts at the time of the second, so no timer follows the running result.
func TestReplyMergeSkipsOneTimerInEachDecisionOfOneRun(t *testing.T) {
	var suite testsuite.WorkflowTestSuite
	e := suite.NewTestWorkflowEnvironment()
	e.SetStartTime(mergeOrigin)
	e.RegisterActivity(&Activities{})
	a := scheduledActivation()
	in := scheduledProgressInput().Step.Input
	nexts := 0
	e.OnActivity("ExecutionDispatchScheduled", mock.Anything, mock.Anything).Return(mergeCompleted, nil)
	e.OnActivity("ExecutionNext", mock.Anything, mock.Anything).Return(func(context.Context, Activation) (Next, error) {
		if nexts++; nexts > 2 {
			return Next{Closed: true}, nil
		}
		return Next{Input: in}, nil
	})
	results := []ScheduledResult{mergeProvisioning, mergeRunning, mergeCompleted}
	var at []time.Duration
	e.OnActivity("ExecutionDecideScheduled", mock.Anything, mock.Anything).Return(func(context.Context, ProgressStepInput) (ScheduledResult, error) {
		at = append(at, e.Now().Sub(mergeOrigin))
		return results[(len(at)-1)%3], nil
	})
	e.ExecuteWorkflow(AgentActivationScheduled, a, nil)
	if err := e.GetWorkflowError(); err != nil || len(at) != 6 {
		t.Fatal("the run ended with", err, "after", len(at), "decide reads")
	}
	for d := 0; d < 2; d++ {
		if gaps := []time.Duration{at[3*d+1] - at[3*d], at[3*d+2] - at[3*d+1]}; !reflect.DeepEqual(gaps, decideAt(250, 0)) {
			t.Error("decision", d+1, "had the gaps", gaps, "between its reads")
		}
	}
}

// Intent: the merge is only for the decide poll. The dispatch stage keeps its timers.
// Preconditions: a dispatch result with ReplyMerge, running in the phase gateway or execution, then completed.
// Witness: the workflow clock. Verdict: the backoff timer of 1 s stays.
func TestReplyMergeLeavesTheDispatchStage(t *testing.T) {
	for _, phase := range []string{"gateway", "execution"} {
		if at := mergeReads(t, ProgressCheckpoint{Version: 1, Stage: "dispatch"}, mergeResult(runtimewire.Running, phase, true), mergeCompleted); !reflect.DeepEqual(at, decideAt(0, 1000)) {
			t.Error("a dispatch result in", phase, "read at", at)
		}
	}
}

// replyMergeHistory is the history of one decide poll: two running results in execution, then a completed result.
// field is the ReplyMerge field of the running results (a new execution role with the setting on). After the first
// running result, the history has the marker scheduled-step-reply-merge (a new workflow worker), the 250 ms timer (main,
// or an old workflow worker in a rolling deploy), both, or neither. The second running result keeps its timer.
// The markers are real version markers.
func replyMergeHistory(t *testing.T, field, marker, timer bool) *historypb.History {
	queue := &taskqueuepb.TaskQueue{Name: "q"}
	dc := converter.GetDefaultDataConverter()
	var events []*historypb.HistoryEvent
	add := func(kind enumspb.EventType, e *historypb.HistoryEvent) int64 {
		e.EventId, e.EventTime, e.EventType = int64(len(events)+1), timestamppb.New(mergeOrigin), kind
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
	mark := func(done int64, change string) {
		add(enumspb.EVENT_TYPE_MARKER_RECORDED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes: &historypb.MarkerRecordedEventAttributes{MarkerName: "Version", Details: map[string]*commonpb.Payloads{"change-id": payloads(change), "version": payloads(workflow.Version(1)), "version-search-attribute-updated": payloads(false)}, WorkflowTaskCompletedEventId: done}}})
	}
	activity := func(done int64, r ScheduledResult) {
		s := add(enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &historypb.ActivityTaskScheduledEventAttributes{ActivityId: strconv.Itoa(len(events) + 1), ActivityType: &commonpb.ActivityType{Name: "ExecutionDecideScheduled"}, TaskQueue: queue, WorkflowTaskCompletedEventId: done}}})
		st := add(enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_ActivityTaskStartedEventAttributes{ActivityTaskStartedEventAttributes: &historypb.ActivityTaskStartedEventAttributes{ScheduledEventId: s}}})
		add(enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &historypb.ActivityTaskCompletedEventAttributes{ScheduledEventId: s, StartedEventId: st, Result: payloads(r)}}})
	}
	sleep := func(done int64) int64 {
		id := add(enumspb.EVENT_TYPE_TIMER_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_TimerStartedEventAttributes{TimerStartedEventAttributes: &historypb.TimerStartedEventAttributes{TimerId: strconv.Itoa(len(events) + 1), StartToFireTimeout: durationpb.New(250 * time.Millisecond), WorkflowTaskCompletedEventId: done}}})
		add(enumspb.EVENT_TYPE_TIMER_FIRED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &historypb.TimerFiredEventAttributes{TimerId: strconv.Itoa(int(id)), StartedEventId: id}}})
		return task()
	}
	running := mergeResult(runtimewire.Running, "execution", field)
	add(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes: &historypb.WorkflowExecutionStartedEventAttributes{WorkflowType: &commonpb.WorkflowType{Name: "poll"}, TaskQueue: queue}}})
	done := task()
	mark(done, "scheduled-step-bounded-poll")
	mark(done, "scheduled-step-ready-poll")
	activity(done, running)
	done = task()
	if marker {
		mark(done, "scheduled-step-reply-merge")
	}
	if timer {
		done = sleep(done)
	}
	activity(done, running)
	activity(sleep(task()), mergeCompleted)
	done = task()
	add(enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED, &historypb.HistoryEvent{Attributes: &historypb.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes: &historypb.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId: done}}})
	return &historypb.History{Events: events}
}

// Intent: the new workflow code replays each history that main and a rolling deploy can write.
// Preconditions: histories with real version markers (no mocked GetVersion). Action: replay on pollScheduled.
// Witness: the Temporal replayer, which fails on each command that the history does not have.
// Verdict: a main history (no field, a timer), a rolling deploy history (the field, the timer of an old workflow worker,
// no marker) and a new history (the field, the marker, no timer) replay. The control history (the field, no marker and
// no timer) does not replay, so the replayer checks the timer.
func TestReplyMergeHistoriesOfARollingDeployReplay(t *testing.T) {
	for _, c := range []struct {
		name                 string
		field, marker, timer bool
		replays              bool
	}{
		{"main", false, false, true, true},
		{"rolling deploy", true, false, true, true},
		{"new", true, true, false, true},
		{"control", true, false, false, false},
	} {
		r := worker.NewWorkflowReplayer()
		r.RegisterWorkflowWithOptions(func(ctx workflow.Context) error {
			ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
			cp := ProgressCheckpoint{Version: 1, Stage: "decide"}
			observations := 0
			return pollScheduled(ctx, "ExecutionDecideScheduled", scheduledProgressInput(), progressActivation(), &cp, &observations)
		}, workflow.RegisterOptions{Name: "poll"})
		if err := r.ReplayWorkflowHistory(nil, replyMergeHistory(t, c.field, c.marker, c.timer)); (err == nil) != c.replays {
			t.Error("the", c.name, "history: want replay", c.replays, "error", err)
		}
	}
}
