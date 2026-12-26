package postgres

import (
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The test's safety gate must reject an incomplete, stale or unrelated history
// witness, or it could silently reintroduce the original fault boundary.
func TestProgressReplacementWitnessRequiresCorrelatedPendingTimer(t *testing.T) {
	now := time.Date(2026, 10, 26, 12, 0, 0, 0, time.UTC)
	p := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: now, Deadline: now.Add(15 * time.Second)}
	payload, err := converter.GetDefaultDataConverter().ToPayloads(execution.ScheduledResult{Progress: p})
	if err != nil {
		t.Fatal(err)
	}
	base := &history.History{Events: []*history.HistoryEvent{
		{EventId: 1, Attributes: &history.HistoryEvent_ActivityTaskScheduledEventAttributes{ActivityTaskScheduledEventAttributes: &history.ActivityTaskScheduledEventAttributes{ActivityType: &common.ActivityType{Name: "ExecutionDecideScheduled"}}}},
		{EventId: 3, Attributes: &history.HistoryEvent_ActivityTaskCompletedEventAttributes{ActivityTaskCompletedEventAttributes: &history.ActivityTaskCompletedEventAttributes{ScheduledEventId: 1, StartedEventId: 2, Result: payload}}},
		{EventId: 6, Attributes: &history.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes: &history.WorkflowTaskCompletedEventAttributes{ScheduledEventId: 4, StartedEventId: 5}}},
		{EventId: 7, EventTime: timestamppb.New(now), Attributes: &history.HistoryEvent_TimerStartedEventAttributes{TimerStartedEventAttributes: &history.TimerStartedEventAttributes{WorkflowTaskCompletedEventId: 6, StartToFireTimeout: durationpb.New(5 * time.Second)}}},
	}}
	if e := pendingExecutionTimer(base, p, now); e == nil || e.EventId != 7 {
		t.Fatal("complete pending witness rejected")
	}
	scheduled := proto.Clone(base).(*history.History)
	busy, _ := converter.GetDefaultDataConverter().ToPayloads(execution.ScheduledResult{Busy: &execution.SchedulingWait{Origin: now, Deadline: p.Deadline}, Progress: p})
	scheduled.Events[1].GetActivityTaskCompletedEventAttributes().Result = busy
	if pendingExecutionTimer(scheduled, p, now) != nil {
		t.Fatal("capacity wait accepted as provider observation")
	}

	for _, tc := range []struct {
		name   string
		change func(*history.History)
	}{
		{"no_activity_completion", func(h *history.History) { h.Events = append(h.Events[:1], h.Events[2:]...) }},
		{"no_workflow_commit", func(h *history.History) { h.Events = append(h.Events[:2], h.Events[3:]...) }},
		{"wrong_activity", func(h *history.History) {
			h.Events[0].GetActivityTaskScheduledEventAttributes().ActivityType.Name = "ExecutionDispatchScheduled"
		}},
		{"wrong_timer_commit", func(h *history.History) {
			h.Events[3].GetTimerStartedEventAttributes().WorkflowTaskCompletedEventId = 2
		}},
		{"fired", func(h *history.History) {
			h.Events = append(h.Events, &history.HistoryEvent{EventId: 8, Attributes: &history.HistoryEvent_TimerFiredEventAttributes{TimerFiredEventAttributes: &history.TimerFiredEventAttributes{StartedEventId: 7}}})
		}},
		{"cancelled", func(h *history.History) {
			h.Events = append(h.Events, &history.HistoryEvent{EventId: 8, Attributes: &history.HistoryEvent_TimerCanceledEventAttributes{TimerCanceledEventAttributes: &history.TimerCanceledEventAttributes{StartedEventId: 7}}})
		}},
		{"unrelated_later_timer", func(h *history.History) {
			scheduled := proto.Clone(h.Events[0]).(*history.HistoryEvent)
			scheduled.EventId = 8
			commit := proto.Clone(h.Events[2]).(*history.HistoryEvent)
			commit.EventId = 12
			timer := proto.Clone(h.Events[3]).(*history.HistoryEvent)
			timer.EventId = 13
			timer.GetTimerStartedEventAttributes().WorkflowTaskCompletedEventId = 12
			h.Events = append(h.Events, scheduled, commit, timer)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := proto.Clone(base).(*history.History)
			tc.change(h)
			if pendingExecutionTimer(h, p, now) != nil {
				t.Fatal("invalid history established replacement precondition")
			}
		})
	}
	for _, changed := range []runtimewire.Progress{
		{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: now, Deadline: now.Add(14 * time.Second)},
		{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: now.Add(time.Second), Deadline: p.Deadline},
	} {
		if pendingExecutionTimer(base, changed, now) != nil {
			t.Fatal("mismatched persisted grant accepted")
		}
	}
	if pendingExecutionTimer(base, p, now.Add(5*time.Second)) != nil {
		t.Fatal("elapsed pending timer accepted")
	}
	if pendingExecutionTimer(base, p, p.Deadline) != nil {
		t.Fatal("expired useful grant accepted")
	}
}
