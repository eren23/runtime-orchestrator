package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/encoding/protojson"
)

// Hold a real store observation before Temporal can commit the activity result.
// This makes the old launch-only precondition demonstrably insufficient.
type heldProgressStore struct {
	*Store
	entered chan runtimewire.Progress
	release chan struct{}
	once    sync.Once
	hold    sync.Once
}

func newHeldProgressStore(s *Store) *heldProgressStore {
	return &heldProgressStore{Store: s, entered: make(chan runtimewire.Progress, 1), release: make(chan struct{})}
}
func (s *heldProgressStore) unblock() { s.once.Do(func() { close(s.release) }) }
func (s *heldProgressStore) RemoteStepProgress(ctx context.Context, a execution.Activation, in program.Input) (program.Output, runtimewire.Progress, error) {
	out, p, err := s.Store.RemoteStepProgress(ctx, a, in)
	if err == nil && p.State == runtimewire.Running {
		s.hold.Do(func() {
			s.entered <- p
			select {
			case <-s.release:
			case <-ctx.Done():
				err = ctx.Err()
			}
		})
	}
	return out, p, err
}

func readProgressHistory(ctx context.Context, tc client.Client, a execution.Activation) (*history.History, error) {
	h := &history.History{}
	it := tc.GetWorkflowHistory(ctx, a.ID(), "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for it.HasNext() {
		e, err := it.Next()
		if err != nil {
			return h, err
		}
		if len(h.Events) >= 256 {
			return h, fmt.Errorf("progress diagnostic history exceeds 256 events")
		}
		h.Events = append(h.Events, e)
	}
	return h, nil
}

// A completed execution observation followed by a timer committed in the next
// workflow task is the fault boundary. A launch or provisioning timer is not.
func pendingExecutionTimer(h *history.History, expected runtimewire.Progress, now time.Time) *history.HistoryEvent {
	return pendingProgressTimer(h, expected, now, "ExecutionDecideScheduled", "execution")
}

func pendingProgressTimer(h *history.History, expected runtimewire.Progress, now time.Time, scheduledName, phase string) *history.HistoryEvent {
	scheduled := map[int64]string{}
	completed := int64(0)
	taskCompleted := int64(0)
	var timer *history.HistoryEvent
	for _, e := range h.Events {
		if x := e.GetActivityTaskScheduledEventAttributes(); x != nil {
			scheduled[e.EventId] = x.ActivityType.GetName()
			// Any subsequently dispatched activity means we missed the idle boundary.
			completed = 0
			taskCompleted = 0
			timer = nil
		}
		if x := e.GetActivityTaskCompletedEventAttributes(); x != nil && scheduled[x.ScheduledEventId] == scheduledName {
			var result execution.ScheduledResult
			decodeErr := converter.GetDefaultDataConverter().FromPayloads(x.Result, &result)
			p := result.Progress
			if result.Busy != nil {
				continue
			}
			if decodeErr == nil && p.State == runtimewire.Running && p.Phase == phase && p.Deadline.Equal(expected.Deadline) && p.StartedAt.Equal(expected.StartedAt) {
				completed = e.EventId
				taskCompleted = 0
			}
		}
		if e.GetWorkflowTaskCompletedEventAttributes() != nil && completed != 0 && e.EventId > completed {
			taskCompleted = e.EventId
		}
		if x := e.GetTimerStartedEventAttributes(); x != nil && completed != 0 && x.WorkflowTaskCompletedEventId == taskCompleted && taskCompleted > completed {
			timer = e
		}
		if x := e.GetTimerFiredEventAttributes(); x != nil && timer != nil && x.StartedEventId == timer.EventId {
			timer = nil
		}
		if x := e.GetTimerCanceledEventAttributes(); x != nil && timer != nil && x.StartedEventId == timer.EventId {
			timer = nil
		}
	}
	if timer == nil || !now.Before(expected.Deadline) || !now.Before(timer.EventTime.AsTime().Add(timer.GetTimerStartedEventAttributes().StartToFireTimeout.AsDuration())) {
		return nil
	}
	return timer
}

func waitExecutionTimer(t *testing.T, ctx context.Context, tc client.Client, a execution.Activation, p runtimewire.Progress) *history.HistoryEvent {
	t.Helper()
	return waitProgressTimer(t, ctx, tc, a, p, "ExecutionDecideScheduled", "execution")
}

func waitProgressTimer(t *testing.T, ctx context.Context, tc client.Client, a execution.Activation, p runtimewire.Progress, scheduled, phase string) *history.HistoryEvent {
	t.Helper()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		h, err := readProgressHistory(ctx, tc, a)
		if err != nil {
			t.Fatal(err)
		}
		if timer := pendingProgressTimer(h, p, time.Now(), scheduled, phase); timer != nil {
			return timer
		}
		if !time.Now().Before(p.Deadline) {
			t.Fatal("original execution grant expired before durable poll precondition")
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("no committed execution timer", ctx.Err())
		}
	}
}

// Runs before activationServices deletes history. Default failure evidence is
// bounded and excludes payloads, credentials, URLs and input/output content.
// Full synthetic fixture history requires explicit local opt-in.
func captureProgressEvidence(t *testing.T, s *Store, tc client.Client, a execution.Activation, p *progressProvider) {
	t.Helper()
	if !t.Failed() && os.Getenv("ORCHESTRATOR_TEST_PROGRESS_HISTORY") != "1" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	h, err := readProgressHistory(ctx, tc, a)
	if err != nil {
		t.Log("history diagnostic:", err)
	}
	type eventSummary struct {
		ID                               int64
		At                               time.Time
		Type                             string
		Activity, Timeout                string
		TimerDuration                    time.Duration
		Scheduled, Started, WorkflowTask int64
		State, Phase                     string
		Deadline, ExecutionStarted       time.Time
	}
	events := make([]eventSummary, 0, len(h.Events))
	for _, e := range h.Events {
		v := eventSummary{ID: e.EventId, At: e.EventTime.AsTime(), Type: e.EventType.String()}
		if x := e.GetActivityTaskScheduledEventAttributes(); x != nil {
			v.Activity = x.ActivityType.GetName()
		}
		if x := e.GetActivityTaskStartedEventAttributes(); x != nil {
			v.Scheduled = x.ScheduledEventId
		}
		if x := e.GetActivityTaskCompletedEventAttributes(); x != nil {
			v.Scheduled = x.ScheduledEventId
			v.Started = x.StartedEventId
			var progress runtimewire.Progress
			if converter.GetDefaultDataConverter().FromPayloads(x.Result, &progress) == nil && progress.Version == 1 {
				v.State = string(progress.State)
				v.Phase = progress.Phase
				v.Deadline = progress.Deadline
				v.ExecutionStarted = progress.StartedAt
			}
		}
		if x := e.GetActivityTaskTimedOutEventAttributes(); x != nil {
			v.Scheduled = x.ScheduledEventId
			v.Started = x.StartedEventId
			v.Timeout = x.Failure.GetTimeoutFailureInfo().GetTimeoutType().String()
		}
		if x := e.GetWorkflowTaskStartedEventAttributes(); x != nil {
			v.Scheduled = x.ScheduledEventId
		}
		if x := e.GetWorkflowTaskCompletedEventAttributes(); x != nil {
			v.Scheduled = x.ScheduledEventId
			v.Started = x.StartedEventId
		}
		if x := e.GetWorkflowTaskTimedOutEventAttributes(); x != nil {
			v.Timeout = x.TimeoutType.String()
			v.Scheduled = x.ScheduledEventId
			v.Started = x.StartedEventId
		}
		if x := e.GetWorkflowTaskFailedEventAttributes(); x != nil {
			v.Scheduled = x.ScheduledEventId
			v.Started = x.StartedEventId
		}
		if x := e.GetTimerStartedEventAttributes(); x != nil {
			v.WorkflowTask = x.WorkflowTaskCompletedEventId
			v.TimerDuration = x.StartToFireTimeout.AsDuration()
		}
		if x := e.GetTimerFiredEventAttributes(); x != nil {
			v.Started = x.StartedEventId
		}
		events = append(events, v)
	}
	var attempt, state, cleanup string
	var placement, object []byte
	var hasResult bool
	err = s.pool.QueryRow(ctx, `SELECT attempt,state,cleanup,placement,object,result IS NOT NULL FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&attempt, &state, &cleanup, &placement, &object, &hasResult)
	x, runErr := s.Get(ctx, a.Scope)
	agent, agentErr := s.Agent(ctx, a.Scope, a.AgentID)
	runID := ""
	if len(h.Events) > 0 {
		runID = h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetOriginalExecutionRunId()
	}
	runnerResult, runnerErr := p.runnerResult()
	var persistedPlacement runtimewire.Placement
	var persistedObject runtimewire.Object
	if e := json.Unmarshal(placement, &persistedPlacement); e != nil {
		t.Log("diagnostic placement decode:", e)
	}
	if e := json.Unmarshal(object, &persistedObject); e != nil {
		t.Log("diagnostic object decode:", e)
	}
	persistedPhase := "provisioning"
	if persistedObject.ExecutionDeadline != nil {
		persistedPhase = "execution"
	}
	summary := struct {
		PersistedPhase                                                                      string
		PersistedProvisionDeadline, PersistedExecutionStartedAt, PersistedExecutionDeadline *time.Time
		RunID, RunnerState                                                                  string
		Workflow                                                                            string
		Events                                                                              []eventSummary
		Attempt, State, Cleanup, PlacementDigest, ObjectDigest, AgentStatus                 string
		HasResult                                                                           bool
		Reserved, Used                                                                      int64
		Creates, Executes, Launches, GetResults                                             int32
	}{persistedPhase, persistedPlacement.ProvisionDeadline, persistedObject.ExecutionStartedAt, persistedObject.ExecutionDeadline, runID, runnerResult.State, a.ID(), events, attempt, state, cleanup, program.Digest(placement), program.Digest(object), agent.Status, hasResult, x.Reserved.Micros, x.Used.Micros, p.creates.Load(), p.executes.Load(), p.launch.calls.Load(), p.getResults.Load()}
	raw, _ := json.MarshalIndent(summary, "", "  ")
	dir := filepath.Join("..", "..", ".work", "progress-diagnostics")
	if e := os.MkdirAll(dir, 0700); e != nil {
		t.Log("diagnostic directory:", e)
		return
	}
	prefix := fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
	path := filepath.Join(dir, prefix+".json")
	if e := os.WriteFile(path, raw, 0600); e != nil {
		t.Log("diagnostic write:", e)
	}
	t.Logf("progress evidence %s (%d events); snapshot errors: %v / %v / %v / %v", path, len(events), err, runErr, agentErr, runnerErr)
	if os.Getenv("ORCHESTRATOR_TEST_PROGRESS_HISTORY") == "1" {
		full, e := protojson.Marshal(h)
		if e == nil && len(full) <= 512<<10 {
			e = os.WriteFile(filepath.Join(dir, prefix+".history.json"), full, 0600)
		}
		if e != nil || len(full) > 512<<10 {
			t.Log("full history capture failed or exceeded 512KiB", e)
		}
	}
}

// A completed runner-local output is not permission to publish after the original
// useful grant. Delay collection with a held real observation, not a changed
// persisted deadline or a replacement attempt.
func TestProgressRealOCIExpiredObservationRetainsOwnership(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	p := &progressProvider{t: t, launch: progressLauncher{started: make(chan struct{}), delay: 100 * time.Millisecond}}
	cfg := progressConfig(p)
	cfg.Pool.Seconds = 3 // A separate valid profile; positive replacement keeps 15s.
	if err := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, bytes.Repeat([]byte("k"), 32), true); err != nil {
		t.Fatal(err)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "expired"}
	if _, err := s.Create(ctx, k, core.Budget{Micros: 100}); err != nil {
		t.Fatal(err)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
	exact := []byte(` {"late":9007199254740993} `)
	if _, err := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: exact}); err != nil {
		t.Fatal(err)
	}
	held := newHeldProgressStore(s)
	defer held.unblock()
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{WorkerStopTimeout: time.Second})
	execution.Register(w, &execution.Activities{Store: held})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "expiry", Lease: 3 * time.Second}
	if err := d.Once(ctx); err != nil {
		t.Fatal(err)
	}
	defer captureProgressEvidence(t, s, tc, a, p)
	var observed runtimewire.Progress
	select {
	case observed = <-held.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var placement, object, input []byte
	if err := s.pool.QueryRow(ctx, `SELECT placement,object,input FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent='a'`, k.OrganizationID, k.ExperimentID).Scan(&placement, &object, &input); err != nil {
		t.Fatal(err)
	}
	// Independently witness persisted output before expiry; it must remain private
	// if useful authority expires while the control-plane observation is held.
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		result, err := p.runnerResult()
		if err == nil && result.State == "completed" {
			out, decodeErr := runtimewire.DecodeOutput(result.Output)
			if decodeErr != nil || !bytes.Equal(out.State, exact) {
				t.Fatal("runner output witness", decodeErr)
			}
			if !time.Now().Before(observed.Deadline) {
				t.Fatal("runner did not finish before useful deadline")
			}
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("runner result not persisted", ctx.Err())
		}
	}
	untilExpiry := time.NewTimer(time.Until(observed.Deadline))
	defer untilExpiry.Stop()
	select {
	case <-untilExpiry.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	in, err := runtimewire.DecodeInput(input)
	if err != nil {
		t.Fatal(err)
	}
	_, expired, err := s.RemoteStepProgress(ctx, a, in)
	if err != nil || expired.State != runtimewire.Failed || expired.Phase != "execution" || !expired.Deadline.Equal(observed.Deadline) || !expired.StartedAt.Equal(observed.StartedAt) {
		t.Fatal("store must report original expired grant as Failed", expired, err)
	}
	held.unblock()
	err = tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil)
	var app *temporal.ApplicationError
	if !errors.As(err, &app) || app.Type() != "progress_deadline" {
		t.Fatal("expired original attempt must fail while holding ownership", err)
	}
	var afterPlacement, afterObject, afterInput []byte
	var state, cleanup string
	var resultAbsent bool
	if err = s.pool.QueryRow(ctx, `SELECT placement,object,input,state,cleanup,result IS NULL FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent='a'`, k.OrganizationID, k.ExperimentID).Scan(&afterPlacement, &afterObject, &afterInput, &state, &cleanup, &resultAbsent); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(placement, afterPlacement) || !bytes.Equal(object, afterObject) || !bytes.Equal(input, afterInput) || state != "executing" || cleanup != "pending" || !resultAbsent {
		t.Fatal("expired attempt identity/ownership/result changed", state, cleanup, resultAbsent)
	}
	if p.creates.Load() != 1 || p.executes.Load() != 1 || p.launch.calls.Load() != 1 || p.getResults.Load() != 0 {
		t.Fatal("expiry dispatched or collected an external effect", p.creates.Load(), p.executes.Load(), p.launch.calls.Load(), p.getResults.Load())
	}
	agent, err := s.Agent(ctx, k, "a")
	if err != nil || agent.Status != "blocked" || !bytes.Equal(agent.State, []byte(`{}`)) {
		t.Fatal("late output became useful", agent.Status, err)
	}
	var decisions, actions int
	if err = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_decisions WHERE org=$1 AND run=$2),(SELECT count(*) FROM proposed_actions WHERE org=$1 AND run=$2)`, k.OrganizationID, k.ExperimentID).Scan(&decisions, &actions); err != nil || decisions != 0 || actions != 0 {
		t.Fatal("late decision/actions published", decisions, actions, err)
	}
	x, err := s.Get(ctx, k)
	if err != nil || x.Reserved.Micros != 10 || x.Used.Micros != 0 {
		t.Fatal("expiry released original financial hold", x, err)
	}
	captureProgressEvidence(t, s, tc, a, p) // Preserve the blocked/held witness before cleanup.
	if err = s.ReconcileRuntimeCleanup(ctx, k, "a", program.DecisionID(a.ID(), 0)); err != nil {
		t.Fatal(err)
	}
	x, err = s.Get(ctx, k)
	if err != nil || x.Reserved.Micros != 0 || x.Used.Micros != 7 {
		t.Fatal("cleanup accounting", x, err)
	}
}

// The result bytes are in the database, so no reader needs the pod. The first cleanup pass must be due at once.
// A result alone must not release the physical allocation or the hold. The cleanup pass releases them after the
// observed termination. This test needs PostgreSQL only.
func TestProgressResultMakesFirstCleanupPassDue(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p := &progressProvider{t: t, launch: progressLauncher{started: make(chan struct{})}}
	cfg := progressConfig(p)
	if err := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, bytes.Repeat([]byte("k"), 32), true); err != nil {
		t.Fatal(err)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "early"}
	if _, err := s.Create(ctx, k, core.Budget{Micros: 100}); err != nil {
		t.Fatal(err)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
	if _, err := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	next, err := s.NextInput(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	const witness = `SELECT q.next_at<=clock_timestamp(),r.state,r.cleanup,NOT r.released FROM runtime_attempts r JOIN runtime_cleanup_schedule q ON q.org=r.org AND q.run=r.run AND q.agent=r.agent AND q.decision=r.decision WHERE r.org=$1 AND r.run=$2`
	var due, held bool
	var state, cleanup string
	for {
		_, progress, err := s.RemoteStepProgress(ctx, a, next.Input)
		if err != nil || progress.State == runtimewire.Failed {
			t.Fatal("the step gave no result", progress, err)
		}
		if progress.State == runtimewire.Completed {
			break
		}
		// Control: before the result, the cleanup time is 30 seconds after the placement deadline.
		if err = s.pool.QueryRow(ctx, witness, k.OrganizationID, k.ExperimentID).Scan(&due, &state, &cleanup, &held); err != nil || due || !held {
			t.Fatal("control: the cleanup was due before the result", due, state, held, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err = s.pool.QueryRow(ctx, witness, k.OrganizationID, k.ExperimentID).Scan(&due, &state, &cleanup, &held); err != nil || !due {
		t.Fatal("the result did not make the first cleanup pass due", due, state, err)
	}
	x, err := s.Get(ctx, k)
	if err != nil || state != "result" || cleanup != "pending" || !held || x.Reserved.Micros != 10 || x.Used.Micros != 0 {
		t.Fatal("the result alone released the allocation or the hold", state, cleanup, held, x, err)
	}
	// The cleanup loop takes the due row. Its pass observes the termination. Only then the allocation and the hold go.
	if err = s.DrainRuntimeCleanup(ctx); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err = s.pool.QueryRow(ctx, `SELECT r.cleanup,NOT r.released,(SELECT count(*) FROM runtime_cleanup_schedule) FROM runtime_attempts r WHERE r.org=$1 AND r.run=$2`, k.OrganizationID, k.ExperimentID).Scan(&cleanup, &held, &rows); err != nil || cleanup != "confirmed" || held || rows != 0 {
		t.Fatal("the due pass did not confirm the cleanup", cleanup, held, rows, err)
	}
	x, err = s.Get(ctx, k)
	if err != nil || x.Reserved.Micros != 0 || x.Used.Micros != 7 || p.creates.Load() != 1 || p.executes.Load() != 1 {
		t.Fatal("cleanup accounting", x, p.creates.Load(), p.executes.Load(), err)
	}
}

// staleInspect is the provider of a worker that is behind. The first armed Inspect waits, and then reports an absent pod.
type staleInspect struct {
	*progressProvider
	armed            atomic.Bool
	entered, release chan struct{}
}

func (p *staleInspect) Inspect(ctx context.Context, q runtimewire.Placement) (runtimewire.Object, error) {
	if p.armed.CompareAndSwap(true, false) {
		close(p.entered)
		<-p.release
		return runtimewire.Object{}, errors.New("the pod is absent")
	}
	return p.progressProvider.Inspect(ctx, q)
}

// A worker reads the attempt before another worker stores the result. The cleanup of that result is due at once,
// so the pod can be absent when the first worker inspects it. That worker must give the stored result, with no new
// request to the runner. An unknown observation there can use the last of the eight that a step has.
func TestProgressStaleReaderGetsTheStoredResultAfterEarlyCleanup(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	p := &staleInspect{progressProvider: &progressProvider{t: t, launch: progressLauncher{started: make(chan struct{})}}, entered: make(chan struct{}), release: make(chan struct{})}
	cfg := progressConfig(p.progressProvider)
	cfg.Provider = p
	if err := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, bytes.Repeat([]byte("k"), 32), true); err != nil {
		t.Fatal(err)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "stale"}
	if _, err := s.Create(ctx, k, core.Budget{Micros: 100}); err != nil {
		t.Fatal(err)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
	if _, err := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	next, err := s.NextInput(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	// The step runs until the runner has its result. No worker reads that result.
	for {
		_, progress, err := s.RemoteStepProgress(ctx, a, next.Input)
		if err != nil || progress.State == runtimewire.Failed || progress.State == runtimewire.Completed {
			t.Fatal("the step did not reach running", progress, err)
		}
		if progress.State == runtimewire.Running {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for !p.launch.finished.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	// The late worker reads the attempt with no result, and then waits in Inspect.
	type outcome struct {
		out      program.Output
		progress runtimewire.Progress
		err      error
	}
	late := make(chan outcome, 1)
	p.armed.Store(true)
	go func() {
		out, progress, err := s.RemoteStepProgress(ctx, a, next.Input)
		late <- outcome{out, progress, err}
	}()
	select {
	case <-p.entered:
	case <-ctx.Done():
		t.Fatal("the late worker did not reach Inspect")
	}
	// The other worker stores the result. The cleanup pass is due at once, and it removes the pod.
	var first program.Output
	for {
		out, progress, err := s.RemoteStepProgress(ctx, a, next.Input)
		if err != nil || progress.State == runtimewire.Failed {
			t.Fatal("the step gave no result", progress, err)
		}
		if progress.State == runtimewire.Completed {
			first = out
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err = s.DrainRuntimeCleanup(ctx); err != nil {
		t.Fatal(err)
	}
	var cleanup string
	if err = s.pool.QueryRow(ctx, `SELECT cleanup FROM runtime_attempts WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&cleanup); err != nil || cleanup != "confirmed" {
		t.Fatal("control: the cleanup pass did not remove the pod", cleanup, err)
	}
	requests := p.executes.Load() + p.getResults.Load()
	close(p.release)
	got := <-late
	want, _ := json.Marshal(first)
	have, _ := json.Marshal(got.out)
	if got.err != nil || got.progress.State != runtimewire.Completed || !bytes.Equal(want, have) {
		t.Fatal("the late worker did not give the stored result", got.progress, got.err, string(have))
	}
	if p.executes.Load()+p.getResults.Load() != requests || p.executes.Load() != 1 || p.creates.Load() != 1 {
		t.Fatal("the late worker made a request to the runner", p.executes.Load(), p.getResults.Load(), p.creates.Load())
	}
}
