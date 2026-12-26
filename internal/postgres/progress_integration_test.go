package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runner"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type progressLauncher struct {
	calls    atomic.Int32
	finished atomic.Bool
	started  chan struct{}
	delay    time.Duration
}

func (l *progressLauncher) Run(ctx context.Context, raw []byte, limit int) ([]byte, error) {
	l.calls.Add(1)
	defer l.finished.Store(true)
	close(l.started)
	select {
	case <-time.After(l.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	in, err := runtimewire.DecodeInput(raw)
	if err != nil {
		return nil, err
	}
	return runtimewire.OutputBytes(program.Output{State: in.Event.Data, Actions: []program.Action{{Kind: "finish"}}}), nil
}

type progressProvider struct {
	t          *testing.T
	mu         sync.Mutex
	creates    atomic.Int32
	executes   atomic.Int32
	getResults atomic.Int32
	runnerDir  string
	o          runtimewire.Object
	ready      time.Time
	startup    time.Duration
	launch     progressLauncher
	// Lose the next Execute: loseRequest before the runner sees it, loseReply after the runner saw it.
	loseRequest, loseReply atomic.Bool
	// beforeGetResult, if set, runs before each GetResult reaches the runner.
	beforeGetResult func()
}

func (p *progressProvider) Create(ctx context.Context, q runtimewire.Placement) (runtimewire.Object, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.creates.Add(1)
	b := q.Binding
	b.UID = "uid"
	b.PhysicalUID = "pod"
	p.runnerDir = p.t.TempDir()
	srv, err := runner.New(p.runnerDir, b, q.Credential, &p.launch, 4<<20)
	if err != nil {
		return p.o, err
	}
	srv.BindDiscovery(q.InputDigest)
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/Execute" {
			p.executes.Add(1)
			if p.loseRequest.CompareAndSwap(true, false) {
				panic(http.ErrAbortHandler)
			}
			if p.loseReply.CompareAndSwap(true, false) {
				srv.ServeHTTP(httptest.NewRecorder(), r)
				panic(http.ErrAbortHandler)
			}
		}
		if r.URL.Path == "/v1/GetResult" {
			p.getResults.Add(1)
			if p.beforeGetResult != nil {
				p.beforeGetResult()
			}
		}
		srv.ServeHTTP(w, r)
	}))
	p.t.Cleanup(h.Close)
	p.o = runtimewire.Object{Binding: srv.Identity(), InputDigest: q.InputDigest, RunnerURL: h.URL, ExecutionIdentity: "container"}
	p.ready = time.Now().Add(p.startup)
	return p.observation(), nil
}
func (p *progressProvider) observation() runtimewire.Object {
	o := p.o
	o.Pending = time.Now().Before(p.ready)
	return o
}
func (p *progressProvider) Inspect(context.Context, runtimewire.Placement) (runtimewire.Object, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.observation(), nil
}
func (p *progressProvider) Delete(context.Context, runtimewire.Placement, runtimewire.Object) (runtimewire.Object, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	o := p.o
	o.Terminated = true
	o.BillingFinal = true
	o.CleanupComplete = true
	o.Usage = core.Budget{Micros: 7}
	return o, nil
}
func (p *progressProvider) runnerResult() (runtimewire.Result, error) {
	p.mu.Lock()
	dir := p.runnerDir
	p.mu.Unlock()
	raw, err := os.ReadFile(filepath.Join(dir, "record.json"))
	var record struct{ Result runtimewire.Result }
	if err == nil {
		err = json.Unmarshal(raw, &record)
	}
	return record.Result, err
}
func progressConfig(p *progressProvider) runtimewire.PoolConfig {
	return runtimewire.PoolConfig{Pool: runtimewire.Pool{ID: "progress", Revision: "r1", ProfileRevision: "progress-v1", ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15, Image: "example/app@sha256:" + string(bytes.Repeat([]byte("a"), 64)), Qualification: "fixture", FinancialMode: "estimated", CPU: 100, Memory: 64 << 20, OutputLimit: 131072, Maximum: core.Budget{Micros: 10}}, Organizations: []string{"org"}, Provider: p, TestOnly: true}
}
func registerProgress(t *testing.T, s *Store, k core.Scope, id string, p program.Script) execution.Activation {
	t.Helper()
	ctx := context.Background()
	_, e := s.RegisterAgent(ctx, k, execution.Registration{Version: 1, ProgressVersion: 1, OperationID: id, IdempotencyKey: id, ExpectedRevision: 1, AgentID: id, Program: p, InitialState: []byte(`{}`)})
	if e != nil {
		t.Fatal(e)
	}
	a := execution.Activation{SchedulingVersion: 1, ProgressVersion: 1, Scope: k, AgentID: id, Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	a.Seal()
	return a
}
func TestProgressRealSlowOCIWorkerReplacementAndReplay(t *testing.T) {
	s, dsn, ctx, tc := activationServices(t)
	p := &progressProvider{t: t, startup: 6 * time.Second, launch: progressLauncher{started: make(chan struct{}), delay: 6 * time.Second}}
	cfg := progressConfig(p)
	key := bytes.Repeat([]byte("k"), 32)
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "slow"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 100}); e != nil {
		t.Fatal(e)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
	exact := []byte(` {"n":9007199254740993,"s":"<>&"} `)
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: exact}); e != nil {
		t.Fatal(e)
	}
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{WorkerStopTimeout: time.Second})
	held := newHeldProgressStore(s)
	defer held.unblock()
	execution.Register(w, &execution.Activities{Store: held})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	stopped := false
	defer func() {
		if !stopped {
			w.Stop()
		}
	}()
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "old", Lease: 3 * time.Second}
	if e := d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	defer captureProgressEvidence(t, s, tc, a, p)
	var observed runtimewire.Progress
	select {
	case observed = <-held.entered:
	case <-ctx.Done():
		t.Fatal("child never started", ctx.Err())
	}
	var placement, object, input []byte
	if e := s.pool.QueryRow(ctx, `SELECT placement,object,input FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3`, k.OrganizationID, k.ExperimentID, a.AgentID).Scan(&placement, &object, &input); e != nil {
		t.Fatal(e)
	}
	decoded, decodeErr := runtimewire.DecodeInput(input)
	if decodeErr != nil || !bytes.Equal(decoded.Event.Data, exact) {
		t.Fatal("exact admitted input changed", decodeErr)
	}
	h, err := readProgressHistory(ctx, tc, a)
	if err != nil {
		t.Fatal(err)
	}
	if pendingExecutionTimer(h, observed, time.Now()) != nil {
		t.Fatal("held activity response unexpectedly established a durable execution timer")
	}
	held.unblock()
	timer := waitExecutionTimer(t, ctx, tc, a, observed)
	var admitted runtimewire.Object
	if json.Unmarshal(object, &admitted) != nil || admitted.ExecutionDeadline == nil || admitted.ExecutionStartedAt == nil || !admitted.ExecutionDeadline.Equal(observed.Deadline) || !admitted.ExecutionStartedAt.Equal(observed.StartedAt) {
		t.Fatal("history observation differs from persisted execution grant")
	}
	select {
	case <-p.launch.started:
	default:
		t.Fatal("child launch not witnessed before replacement")
	}
	if p.launch.finished.Load() || !time.Now().Before(observed.Deadline) || !time.Now().Before(timer.EventTime.AsTime().Add(timer.GetTimerStartedEventAttributes().StartToFireTimeout.AsDuration())) {
		t.Fatal("replacement precondition lost: child/timer no longer pending within original grant")
	}
	t.Logf("replacement after committed execution timer event %d, original deadline %s", timer.EventId, observed.Deadline.Format(time.RFC3339Nano))
	w.Stop()
	stopped = true
	reopened, e := OpenForCell(ctx, dsn, s.cell, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	bindFixtureRecovery(t, reopened)
	if e = reopened.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e != nil {
		t.Fatal(e)
	}
	replacement := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(replacement, &execution.Activities{Store: reopened})
	if e = replacement.Start(); e != nil {
		t.Fatal(e)
	}
	defer replacement.Stop()
	if e = tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	got, e := s.Agent(ctx, k, "a")
	if e != nil || !bytes.Equal(got.State, exact) || got.Status != "finished" {
		t.Fatal(got, e)
	}
	if p.creates.Load() != 1 || p.executes.Load() != 1 || p.launch.calls.Load() != 1 {
		t.Fatal("duplicate operation", p.creates.Load(), p.executes.Load(), p.launch.calls.Load())
	}
	var afterPlacement, afterObject, afterInput []byte
	if e = s.pool.QueryRow(ctx, `SELECT placement,object,input FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3`, k.OrganizationID, k.ExperimentID, a.AgentID).Scan(&afterPlacement, &afterObject, &afterInput); e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(placement, afterPlacement) || !bytes.Equal(object, afterObject) || !bytes.Equal(input, afterInput) {
		t.Fatal("deadline or admitted identity reset")
	}
	x, e := s.Get(ctx, k)
	if e != nil || x.Reserved.Micros != 10 {
		t.Fatal("cleanup liability released", x, e)
	}
	if e = s.ReconcileRuntimeCleanup(ctx, k, "a", program.DecisionID(a.ID(), 0)); e != nil {
		t.Fatal(e)
	}
	x, _ = s.Get(ctx, k)
	if x.Reserved.Micros != 0 || x.Used.Micros != 7 {
		t.Fatal("cleanup accounting", x)
	}
	hist := &history.History{}
	it := tc.GetWorkflowHistory(ctx, a.ID(), "", false, 0)
	// Each decide activity waits up to 2 s for progress, and the workflow then waits in a timer.
	// Thus each slow phase must show a durable timer: the 6 s start of the sandbox and the 6 s of the child.
	// The phase of a timer is the phase of the decide result before it. A retry of an activity would wait with no timer.
	provisionTimers, executionTimers := 0, 0
	names, phase := map[int64]string{}, ""
	for it.HasNext() {
		event, e := it.Next()
		if e != nil {
			t.Fatal(e)
		}
		hist.Events = append(hist.Events, event)
		if x := event.GetActivityTaskScheduledEventAttributes(); x != nil {
			names[event.EventId] = x.ActivityType.GetName()
		}
		if x := event.GetActivityTaskStartedEventAttributes(); x != nil && x.GetAttempt() != 1 {
			t.Fatal("slow work waited in an activity retry", names[x.ScheduledEventId], x.GetAttempt())
		}
		if x := event.GetActivityTaskCompletedEventAttributes(); x != nil {
			var r execution.ScheduledResult
			phase = ""
			if names[x.ScheduledEventId] == "ExecutionDecideScheduled" && converter.GetDefaultDataConverter().FromPayloads(x.Result, &r) == nil {
				phase = r.Progress.Phase
			}
		}
		switch {
		case event.GetTimerStartedEventAttributes() == nil:
		case phase == "provisioning":
			provisionTimers++
		case phase == "execution":
			executionTimers++
		}
	}
	if provisionTimers == 0 || executionTimers == 0 {
		t.Fatal("slow work lacked durable timers", provisionTimers, executionTimers)
	}
	replayer := worker.NewWorkflowReplayer()
	replayer.RegisterWorkflow(execution.AgentActivationScheduled)
	if e = replayer.ReplayWorkflowHistory(nil, hist); e != nil {
		t.Fatal(e)
	}
}
