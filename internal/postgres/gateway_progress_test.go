package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type progressGatewayFixture struct {
	mu      sync.Mutex
	invokes atomic.Int32
	lookups atomic.Int32
	started chan struct{}
	request runtimewire.GatewayRequest
	ready   time.Time
	delay   time.Duration
	never   bool
	failed  bool
	change  func(*runtimewire.GatewayProgress) // breaks each reply
}

func (g *progressGatewayFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	var q runtimewire.GatewayRequest
	if json.NewDecoder(r.Body).Decode(&q) != nil {
		http.Error(w, "invalid", 400)
		return
	}
	if r.URL.Path == "/v2/Invoke" {
		g.invokes.Add(1)
		g.request = q
		g.ready = time.Now().Add(g.delay)
		close(g.started)
	} else if r.URL.Path == "/v2/Lookup" {
		g.lookups.Add(1)
	} else {
		http.Error(w, "invalid", 400)
		return
	}
	if q.Key != g.request.Key || q.Digest != g.request.Digest || q.Deadline == nil || !q.Deadline.Equal(*g.request.Deadline) {
		http.Error(w, "conflict", 409)
		return
	}
	p := runtimewire.GatewayProgress{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Running, Deadline: *q.Deadline}, Result: runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest}}
	if g.never {
		p.Progress.State = runtimewire.Unknown
	} else if g.failed {
		p.Progress.State = runtimewire.Failed
	} else if !time.Now().Before(g.ready) {
		p.Progress.State = runtimewire.Completed
		p.Result.Response = []byte(` {"answer":42} `)
		p.Result.ResponseDigest = program.Digest(p.Result.Response)
		p.Result.Usage = core.Budget{Micros: 2}
	}
	if g.change != nil {
		g.change(&p)
	}
	_ = json.NewEncoder(w).Encode(p)
}
func progressGatewaySetup(t *testing.T, s *Store, cfg runtimewire.GatewayConfig) (core.Scope, execution.Activation, program.Action) {
	t.Helper()
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "gateway"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 20}); e != nil {
		t.Fatal(e)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	p := program.Action{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "gateway", Recipient: "b", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(` {"q":9007199254740993} `), Maximum: core.Budget{Micros: 5}}}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{p}}); e != nil {
		t.Fatal(e)
	}
	policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", GatewayTargets: []string{"model"}, GatewayUses: 1})
	if _, e = s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1 WHERE agent='a'`, policy); e != nil {
		t.Fatal(e)
	}
	if e = s.ConfigureGateways(ctx, []runtimewire.GatewayConfig{cfg}); e != nil {
		t.Fatal(e)
	}
	return k, a, p
}
func gatewayProgressConfig(h *httptest.Server) runtimewire.GatewayConfig {
	return runtimewire.GatewayConfig{ProgressVersion: 1, ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Reconcile: true, Transport: runtimewire.GatewayHTTP{URL: h.URL, HTTP: h.Client()}}
}
func TestProgressRealSlowGatewayWorkerReplacement(t *testing.T) {
	s, dsn, ctx, tc := activationServices(t)
	g := &progressGatewayFixture{started: make(chan struct{}), delay: 6 * time.Second}
	h := httptest.NewServer(g)
	defer h.Close()
	cfg := gatewayProgressConfig(h)
	k, a, _ := progressGatewaySetup(t, s, cfg)
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{WorkerStopTimeout: time.Second})
	execution.Register(w, &execution.Activities{Store: s})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	stopped := false
	defer func() {
		if !stopped {
			w.Stop()
		}
	}()
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "first", Lease: 3 * time.Second}
	if e := d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	select {
	case <-g.started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	g.mu.Lock()
	deadline := *g.request.Deadline
	g.mu.Unlock()
	waitProgressTimer(t, ctx, tc, a, runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "gateway", Deadline: deadline}, "ExecutionDispatchScheduled", "gateway")
	w.Stop()
	stopped = true
	reopened, e := OpenForCell(ctx, dsn, s.cell, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	bindFixtureRecovery(t, reopened)
	if e = reopened.ConfigureGateways(ctx, []runtimewire.GatewayConfig{cfg}); e != nil {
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
	var count int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&count); e != nil {
		t.Fatal(e)
	}
	x, e := s.Get(ctx, k)
	if e != nil || count != 1 || g.invokes.Load() != 1 || g.lookups.Load() < 1 || x.Used.Micros != 2 || x.Reserved.Micros != 0 {
		t.Fatal(count, g.invokes.Load(), g.lookups.Load(), x, e)
	}
}
func TestProgressGatewayDeadlineAndCancelledLateResult(t *testing.T) {
	for _, mode := range []string{"deadline", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			g := &progressGatewayFixture{started: make(chan struct{}), delay: time.Hour}
			h := httptest.NewServer(g)
			defer h.Close()
			k, a, p := progressGatewaySetup(t, s, gatewayProgressConfig(h))
			first, e := s.DispatchActionProgress(ctx, a)
			if e != nil || first.State != runtimewire.Running {
				t.Fatal(first, e)
			}
			var before []byte
			if e = s.pool.QueryRow(ctx, `SELECT request FROM gateway_attempts`).Scan(&before); e != nil {
				t.Fatal(e)
			}
			if mode == "deadline" {
				// An old persisted deadline is the test seam; no request after expiry is useful.
				var q runtimewire.GatewayRequest
				if json.Unmarshal(before, &q) != nil {
					t.Fatal("request")
				}
				past := time.Now().Add(-time.Second)
				q.Deadline = &past
				raw, _ := json.Marshal(q)
				if _, e = s.pool.Exec(ctx, `UPDATE gateway_attempts SET request=$1`, raw); e != nil {
					t.Fatal(e)
				}
				next, e := s.DispatchActionProgress(ctx, a)
				if e != nil || next.State != runtimewire.Failed {
					t.Fatal(next, e)
				}
				x, _ := s.Get(ctx, k)
				if x.Reserved.Micros != 5 || g.invokes.Load() != 1 || g.lookups.Load() != 0 {
					t.Fatal(x, g.invokes.Load(), g.lookups.Load())
				}
			} else {
				if _, e = s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: "cancel", ExpectedRevision: 1}); e != nil {
					t.Fatal(e)
				}
				g.mu.Lock()
				g.ready = time.Now().Add(-time.Second)
				g.mu.Unlock()
				if _, e = s.DispatchActionProgress(ctx, a); e != nil {
					t.Fatal(e)
				}
				var count int
				var state, reason string
				if e = s.pool.QueryRow(ctx, `SELECT state,reason FROM proposed_actions WHERE action=$1`, p.ID).Scan(&state, &reason); e != nil {
					t.Fatal(e)
				}
				if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&count); e != nil {
					t.Fatal(e)
				}
				if state != "fenced" || reason != "gateway_result_quarantined" || count != 0 || g.invokes.Load() != 1 {
					t.Fatal(state, reason, count, g.invokes.Load())
				}
			}
		})
	}
}

func TestProgressUnknownGatewayNeverReinvokesOrReleasesHold(t *testing.T) {
	s, dsn := database(t)
	ctx := context.Background()
	g := &progressGatewayFixture{started: make(chan struct{}), never: true}
	h := httptest.NewServer(g)
	defer h.Close()
	cfg := gatewayProgressConfig(h)
	k, a, _ := progressGatewaySetup(t, s, cfg)
	first, e := s.DispatchActionProgress(ctx, a)
	if e != nil || first.State != runtimewire.Unknown {
		t.Fatal(first, e)
	}
	var original []byte
	if e = s.pool.QueryRow(ctx, `SELECT request FROM gateway_attempts`).Scan(&original); e != nil {
		t.Fatal(e)
	}
	reopened, e := OpenForCell(ctx, dsn, s.cell, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	bindFixtureRecovery(t, reopened)
	if e = reopened.ConfigureGateways(ctx, []runtimewire.GatewayConfig{cfg}); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 7; i++ {
		p, e := reopened.DispatchActionProgress(ctx, a)
		if e != nil || p.State != runtimewire.Unknown {
			t.Fatal(p, e)
		}
	}
	if e = (&execution.Activities{Store: reopened}).ExecutionBlock(ctx, a); e != nil {
		t.Fatal(e)
	}
	var after []byte
	var attempts, effects int
	if e = s.pool.QueryRow(ctx, `SELECT request FROM gateway_attempts`).Scan(&after); e != nil {
		t.Fatal(e)
	}
	if e = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM gateway_attempts),(SELECT count(*) FROM effects)`).Scan(&attempts, &effects); e != nil {
		t.Fatal(e)
	}
	x, e := s.Get(ctx, k)
	if e != nil || !bytes.Equal(original, after) || attempts != 1 || effects != 1 || x.Reserved.Micros != 5 || g.invokes.Load() != 1 || g.lookups.Load() != 7 {
		t.Fatal(attempts, effects, x, g.invokes.Load(), g.lookups.Load(), e)
	}
}

// Exercise the real HTTP adapter, reservation CAS and workflow together. The
// only fault seam is the operator transport: its response phase and timeout.
type gatewayPhaseFixture struct {
	states   []string
	invokes  atomic.Int32
	lookups  atomic.Int32
	mu       sync.Mutex
	requests []runtimewire.GatewayRequest
}

func (g *gatewayPhaseFixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var q runtimewire.GatewayRequest
	if json.NewDecoder(r.Body).Decode(&q) != nil {
		http.Error(w, "invalid", 400)
		return
	}
	g.mu.Lock()
	index := len(g.requests)
	g.requests = append(g.requests, q)
	g.mu.Unlock()
	if r.URL.Path == "/v2/Invoke" {
		g.invokes.Add(1)
	} else if r.URL.Path == "/v2/Lookup" {
		g.lookups.Add(1)
	} else {
		http.Error(w, "invalid", 400)
		return
	}
	if index >= len(g.states) {
		http.Error(w, "unexpected extra call", 503)
		return
	}
	state := g.states[index]
	if state == "timeout" {
		select {
		case <-time.After(500 * time.Millisecond):
		case <-r.Context().Done():
		}
		http.Error(w, "late response", 503)
		return
	}
	p := runtimewire.GatewayProgress{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "gateway", Deadline: *q.Deadline}, Result: runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest}}
	switch state {
	case "running_omitted":
		p.Progress.Phase = ""
	case "unknown":
		p.Progress.State = runtimewire.Unknown
	case "unknown_omitted":
		p.Progress.State = runtimewire.Unknown
		p.Progress.Phase = ""
	case "incompatible":
		p.Progress.Phase = "provisioning"
	case "completed":
		p.Progress.State = runtimewire.Completed
		p.Result.Response = []byte(`{"answer":42}`)
		p.Result.ResponseDigest = program.Digest(p.Result.Response)
		p.Result.Usage = core.Budget{Micros: 2}
	}
	_ = json.NewEncoder(w).Encode(p)
}
func (g *gatewayPhaseFixture) assertOriginalRequest(t *testing.T, calls int) {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.requests) != calls || g.invokes.Load() != 1 || int(g.lookups.Load()) != calls-1 {
		t.Fatal("wrong observation/dispatch count", len(g.requests), g.invokes.Load(), g.lookups.Load())
	}
	original, _ := json.Marshal(g.requests[0])
	for _, q := range g.requests[1:] {
		raw, _ := json.Marshal(q)
		if !bytes.Equal(raw, original) {
			t.Fatal("original request/deadline changed")
		}
	}
}
func phaseGatewayConfig(h *httptest.Server) runtimewire.GatewayConfig {
	cfg := gatewayProgressConfig(h)
	transport := cfg.Transport.(runtimewire.GatewayHTTP)
	client := *h.Client()
	client.Timeout = 100 * time.Millisecond
	transport.HTTP = &client
	cfg.Transport = transport
	return cfg
}
func TestProgressGatewayPhaseSequencesReachCompletion(t *testing.T) {
	for _, tc := range []struct {
		name    string
		states  []string
		elapsed time.Duration
	}{
		{"running_then_timeout", []string{"running", "timeout", "running_omitted", "completed"}, 7 * time.Second},
		{"unknown_first", []string{"timeout", "running", "completed"}, 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := database(t)
			g := &gatewayPhaseFixture{states: tc.states}
			h := httptest.NewServer(g)
			defer h.Close()
			k, a, _ := progressGatewaySetup(t, s, phaseGatewayConfig(h))
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestWorkflowEnvironment()
			env.RegisterActivity(&execution.Activities{Store: s})
			start := env.Now()
			env.ExecuteWorkflow(execution.AgentActivationScheduled, a, nil)
			if e := env.GetWorkflowError(); e != nil {
				t.Fatal("valid gateway reconciliation blocked", e)
			}
			if env.Now().Sub(start) < tc.elapsed {
				t.Fatal("expected durable polling timers", env.Now().Sub(start))
			}
			g.assertOriginalRequest(t, len(tc.states))
			x, e := s.Get(context.Background(), k)
			if e != nil || x.Reserved.Micros != 0 || x.Used.Micros != 2 {
				t.Fatal(x, e)
			}
		})
	}
}
func TestProgressGatewayPhaseUnknownBound(t *testing.T) {
	s, _ := database(t)
	g := &gatewayPhaseFixture{states: []string{"running", "timeout", "unknown", "unknown_omitted", "timeout", "unknown", "unknown_omitted", "unknown", "timeout"}}
	h := httptest.NewServer(g)
	defer h.Close()
	k, a, _ := progressGatewaySetup(t, s, phaseGatewayConfig(h))
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterActivity(&execution.Activities{Store: s})
	start := env.Now()
	env.ExecuteWorkflow(execution.AgentActivationScheduled, a, nil)
	var app *temporal.ApplicationError
	if !errors.As(env.GetWorkflowError(), &app) || app.Type() != "progress_unknown" {
		t.Fatal("must block on eighth unknown, not a phase conflict", env.GetWorkflowError())
	}
	if env.Now().Sub(start) < 32*time.Second {
		t.Fatal("unknown reconciliation skipped timers", env.Now().Sub(start))
	}
	g.assertOriginalRequest(t, 9)
	x, e := s.Get(context.Background(), k)
	if e != nil || x.Reserved.Micros != 5 || x.Used.Micros != 0 {
		t.Fatal("unknown hold lost", x, e)
	}
}
func TestProgressGatewayPhaseRejectsIncompatibleHTTPResponse(t *testing.T) {
	s, _ := database(t)
	g := &gatewayPhaseFixture{states: []string{"incompatible"}}
	h := httptest.NewServer(g)
	defer h.Close()
	k, a, _ := progressGatewaySetup(t, s, phaseGatewayConfig(h))
	if _, e := s.DispatchActionProgress(context.Background(), a); !errors.Is(e, core.ErrConflict) {
		t.Fatal("incompatible gateway phase was accepted", e)
	}
	g.assertOriginalRequest(t, 1)
	x, e := s.Get(context.Background(), k)
	if e != nil || x.Reserved.Micros != 5 {
		t.Fatal(x, e)
	}
}

func TestProgressGatewayPhaseRealTemporalReconcilesTimeout(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	g := &gatewayPhaseFixture{states: []string{"running", "timeout", "running_omitted", "completed"}}
	h := httptest.NewServer(g)
	defer h.Close()
	k, a, _ := progressGatewaySetup(t, s, phaseGatewayConfig(h))
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(w, &execution.Activities{Store: s})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "phase-reconcile", Lease: 3 * time.Second}
	if e := d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	if e := tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal("phase change blocked real reconciliation", e)
	}
	g.assertOriginalRequest(t, 4)
	timers := 0
	history := tc.GetWorkflowHistory(ctx, a.ID(), "", false, 0)
	for history.HasNext() {
		event, e := history.Next()
		if e != nil {
			t.Fatal(e)
		}
		if event.GetTimerStartedEventAttributes() != nil {
			timers++
		}
	}
	if timers != 3 {
		t.Fatal("real history must retain each pending observation timer", timers)
	}
	x, e := s.Get(ctx, k)
	if e != nil || x.Used.Micros != 2 || x.Reserved.Micros != 0 {
		t.Fatal(x, e)
	}
}

func TestProgressGatewayPhaseCanonicalObservations(t *testing.T) {
	s, _ := database(t)
	g := &gatewayPhaseFixture{states: []string{"timeout", "running_omitted", "unknown", "unknown_omitted"}}
	h := httptest.NewServer(g)
	defer h.Close()
	_, a, _ := progressGatewaySetup(t, s, phaseGatewayConfig(h))
	var deadline time.Time
	for _, want := range []runtimewire.ProgressState{runtimewire.Unknown, runtimewire.Running, runtimewire.Unknown, runtimewire.Unknown} {
		p, e := s.DispatchActionProgress(context.Background(), a)
		if e != nil || p.State != want || p.Phase != "gateway" || !p.StartedAt.IsZero() {
			t.Fatal("noncanonical gateway observation", p, e)
		}
		if deadline.IsZero() {
			deadline = p.Deadline
		} else if !p.Deadline.Equal(deadline) {
			t.Fatal("original deadline changed")
		}
	}
	g.assertOriginalRequest(t, 4)
}
