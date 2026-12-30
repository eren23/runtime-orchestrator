package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	router "github.com/eren23/runtime-orchestrator/internal/integration/openrouter"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runner"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// askingAgent is an agent with its own code. It asks the model, and it asks again after each reply that is not
// complete. A complete reply is its final state. After the event twoCalls, it asks two questions in one decision and no more.
type askingAgent struct{}

const twoCalls = `{"calls":2}`

func (askingAgent) Run(_ context.Context, raw []byte, _ int) ([]byte, error) {
	in, e := runtimewire.DecodeInput(raw)
	if e != nil {
		return nil, e
	}
	if bytes.Contains(in.Event.Data, []byte(`"completed"`)) {
		return runtimewire.OutputBytes(program.Output{State: in.Event.Data, Actions: []program.Action{{Kind: "finish"}}}), nil
	}
	ask := program.Action{Kind: "gateway", Recipient: "a", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(`{"input":"hello"}`), Maximum: core.Budget{Tokens: 10000, Micros: 100000}}}
	if string(in.State) == twoCalls {
		return runtimewire.OutputBytes(program.Output{State: in.State}), nil
	}
	if string(in.Event.Data) == twoCalls {
		return runtimewire.OutputBytes(program.Output{State: in.Event.Data, Actions: []program.Action{ask, ask}}), nil
	}
	return runtimewire.OutputBytes(program.Output{State: in.State, Actions: []program.Action{ask}}), nil
}

// stepProvider gives each step its own real runner in this process.
type stepProvider struct {
	t    *testing.T
	mu   sync.Mutex
	pods map[string]runtimewire.Object
}

func (p *stepProvider) Create(_ context.Context, q runtimewire.Placement) (runtimewire.Object, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	b := q.Binding
	b.UID, b.PhysicalUID = "uid-"+b.Attempt[:8], "pod-"+b.Attempt[:8]
	dir, e := os.MkdirTemp("", "step")
	if e != nil {
		return runtimewire.Object{}, e
	}
	p.t.Cleanup(func() { os.RemoveAll(dir) })
	srv, e := runner.New(dir, b, q.Credential, askingAgent{}, 4<<20)
	if e != nil {
		return runtimewire.Object{}, e
	}
	srv.BindDiscovery(q.InputDigest)
	h := httptest.NewServer(srv)
	p.t.Cleanup(h.Close)
	p.pods[b.Attempt] = runtimewire.Object{Binding: srv.Identity(), InputDigest: q.InputDigest, RunnerURL: h.URL, ExecutionIdentity: "container"}
	return p.pods[b.Attempt], nil
}
func (p *stepProvider) Inspect(_ context.Context, q runtimewire.Placement) (runtimewire.Object, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if o, ok := p.pods[q.Binding.Attempt]; ok {
		return o, nil
	}
	return runtimewire.Object{}, runtimewire.ErrUnknown
}
func (p *stepProvider) Delete(_ context.Context, _ runtimewire.Placement, o runtimewire.Object) (runtimewire.Object, error) {
	o.Terminated, o.BillingFinal, o.CleanupComplete, o.Usage = true, true, true, core.Budget{Micros: 1}
	return o, nil
}

// modelWire sends the requests of the adapter to the stub of the test process.
type modelWire string

func (m modelWire) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.URL.Scheme, r.URL.Host = "http", string(m)
	return http.DefaultTransport.RoundTrip(r)
}

// askingSeconds is the useful time of a call. A slow answer of the stub takes longer than one observation of 5 s.
const askingSeconds = 8

// configureAsking gives a store the runtime of the asking agent and the model gateway. Each process calls it.
func configureAsking(t *testing.T, s *Store, stub string) runtimewire.PoolConfig {
	t.Helper()
	ctx := context.Background()
	pool := progressConfig(nil)
	pool.Provider = &stepProvider{t: t, pods: map[string]runtimewire.Object{}}
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{pool}, bytes.Repeat([]byte("k"), 32), true); e != nil {
		t.Fatal(e)
	}
	c := routerConfig()
	a, e := router.New(c, s, modelWire(stub))
	if e != nil {
		t.Fatal(e)
	}
	binding, _ := c.Binding()
	if e = s.ConfigureGateways(ctx, []runtimewire.GatewayConfig{{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Tokens: 10000, Micros: 100000}, ProgressVersion: 1, DeadlineSeconds: askingSeconds, ConfigurationDigest: binding.Digest, Transport: a, Reconcile: true}}); e != nil {
		t.Fatal(e)
	}
	return pool
}

// modelStub is the provider in the test process, so it survives the kill. It answers each call after the first one.
type modelStub struct {
	mu      sync.Mutex
	paid    int
	lookups []string
	first   chan struct{}
	silent  bool // The first call gets no header, so it has no generation ID.
	slow    time.Duration
}

func (m *modelStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	m.mu.Lock()
	n := m.paid + 1
	if r.Method == "GET" {
		m.lookups = append(m.lookups, r.URL.Query().Get("id"))
	} else {
		m.paid = n
	}
	m.mu.Unlock()
	if r.Method == "GET" {
		fmt.Fprintf(w, `{"data":{"id":%q,"total_cost":0.000312,"native_tokens_prompt":100,"native_tokens_completion":20,"finish_reason":"stop"}}`, r.URL.Query().Get("id"))
		return
	}
	if n == 1 && m.silent {
		close(m.first)
		<-r.Context().Done()
		return
	}
	id := fmt.Sprintf("gen-%d", n)
	w.Header().Set("X-Generation-Id", id)
	w.WriteHeader(200)
	w.(http.Flusher).Flush()
	if n == 1 {
		close(m.first)
		<-r.Context().Done()
		return
	}
	time.Sleep(m.slow)
	_, _ = io.WriteString(w, strings.ReplaceAll(routerStream("answer", "stop", routerUsage), "gen-1", id))
}

// Intent: a crash during a model call does not stop the agent, and nobody pays two times for one call.
// Preconditions: an agent with its own code, a real worker process, PostgreSQL and Temporal.
// Fault: SIGKILL of the worker process after the provider accepted the request.
// Witness: the provider stub in the test process, the inbox, the ledger and the state of the agent.
// Verdict: the agent gets one reply_lost event, asks again as a new operation, gets the answer and finishes. No operator
// acts, and no retry of the agent is necessary. A second question of the same decision also gets its answer. The maintenance pass settles the cost of a lost call with a generation ID, and the reservation of a call with no ID
// stays held.
func TestRealCrashDuringAModelCallDoesNotStopTheAgent(t *testing.T) {
	for _, maintenance := range []string{"during the call", "after the run", "no generation ID", "two calls in one decision"} {
		t.Run(maintenance, func(t *testing.T) {
			t.Parallel()
			start := "{}"
			if maintenance == "two calls in one decision" {
				start = twoCalls
			}
			crashDuringAModelCall(t, maintenance != "after the run", maintenance == "no generation ID", start)
		})
	}
}

// awaitRunningCall waits until the history of the activation has a result that says "running" for a gateway call.
func awaitRunningCall(t *testing.T, ctx context.Context, tc client.Client, id string) {
	t.Helper()
	for ; ctx.Err() == nil; time.Sleep(50 * time.Millisecond) {
		for history := tc.GetWorkflowHistory(ctx, id, "", false, 0); history.HasNext(); {
			event, e := history.Next()
			if e != nil {
				t.Fatal(e)
			}
			var r execution.ScheduledResult
			done := event.GetActivityTaskCompletedEventAttributes()
			if done != nil && converter.GetDefaultDataConverter().FromPayloads(done.Result, &r) == nil && r.Progress.State == runtimewire.Running && r.Progress.Operation != "" {
				return
			}
		}
	}
	t.Fatal("no observation of the running call", ctx.Err())
}

func crashDuringAModelCall(t *testing.T, maintained, silent bool, start string) {
	s, dsn, ctx, tc := activationServices(t)
	stub := &modelStub{first: make(chan struct{}), silent: silent}
	if start == twoCalls {
		stub.slow = 5500 * time.Millisecond
	}
	h := httptest.NewServer(stub)
	defer h.Close()
	address := strings.TrimPrefix(h.URL, "http://")
	pool := configureAsking(t, s, address)
	k := core.Scope{OrganizationID: "org", ExperimentID: "crash"}
	if _, e := s.Create(ctx, k, core.Budget{Tokens: 100000, Micros: 1000000}); e != nil {
		t.Fatal(e)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: pool.Pool.ID, PoolRevision: pool.Pool.Revision, ProfileRevision: pool.Pool.ProfileRevision, Image: pool.Pool.Image}})
	policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", GatewayTargets: []string{"model"}, GatewayUses: 8})
	if _, e := s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1`, policy); e != nil {
		t.Fatal(e)
	}
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(start)}); e != nil {
		t.Fatal(e)
	}
	killed := startWorkerProcessWithGate(t, ctx, dsn, s.cell, os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS"), "model="+address)
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "test", Lease: 3 * time.Second}
	if e := d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	select {
	case <-stub.first:
	case <-ctx.Done():
		t.Fatal("the model got no request", ctx.Err())
	}
	// The generation ID is durable. The kill is the only fault.
	for id := ""; id == "" && !silent; time.Sleep(20 * time.Millisecond) {
		if e := s.pool.QueryRow(ctx, `SELECT provider_id FROM model_operations`).Scan(&id); e != nil {
			t.Fatal(e)
		}
	}
	if start == twoCalls {
		// The workflow must know the deadline of the first call, or the second deadline is not a change.
		awaitRunningCall(t, ctx, tc, a.ID())
	}
	killed.stop()
	startWorkerProcessWithGate(t, ctx, dsn, s.cell, os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS"), "model="+address)
	if maintained {
		pass, stop := context.WithCancel(ctx)
		defer stop()
		go d.RunMaintenance(pass)
	}
	if e := tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
		g, _ := s.Agent(ctx, k, "a")
		t.Fatalf("the agent is %s with the reason %q: %v", g.Status, g.Reason, e)
	}
	answer := `{"disposition":"completed","text":"answer"}`
	g, e := s.Agent(ctx, k, "a")
	if e != nil || g.Status != "finished" || string(g.State) != answer || g.ActiveGeneration > 1 {
		t.Fatal(g.Status, g.Reason, string(g.State), g.ActiveGeneration, e)
	}
	events := []string{}
	rows, e := s.pool.Query(ctx, `SELECT request FROM agent_inbox ORDER BY sequence`)
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		if e = rows.Scan(&raw); e != nil {
			t.Fatal(e)
		}
		sub, _ := decodeSubmission(raw)
		events = append(events, string(sub.Data))
	}
	if fmt.Sprint(events) != fmt.Sprint([]string{start, lostEvent, answer}) {
		t.Fatal("events of the agent", events)
	}
	wantUsed, wantHeld, wantEnded, wantLookups := 312+467, 0, 2, "[gen-1]"
	if silent {
		wantUsed, wantHeld, wantEnded, wantLookups = 467, 3890, 1, "[]"
	}
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(200 * time.Millisecond) {
		if !maintained {
			if e = s.DrainModelAccounting(ctx); e != nil && !errors.Is(e, core.ErrNotFound) {
				t.Fatal(e)
			}
		}
		var used, held, operations, retries int
		if e = s.pool.QueryRow(ctx, `SELECT used_micros,held_micros,(SELECT count(*) FROM model_operations WHERE state='terminal'),(SELECT count(*) FROM execution_retries) FROM model_run_usage`).Scan(&used, &held, &operations, &retries); e != nil {
			t.Fatal(e)
		}
		if used == wantUsed && held == wantHeld && operations == wantEnded && retries == 0 {
			break
		}
		if time.Now().After(end) {
			t.Fatal("ledger", used, held, operations, retries)
		}
	}
	stub.mu.Lock()
	defer stub.mu.Unlock()
	if stub.paid != 2 || fmt.Sprint(stub.lookups) != wantLookups {
		t.Fatal("requests to the provider", stub.paid, stub.lookups)
	}
}

// Intent: a retry never runs a step again whose outcome is not certain. A step that did not start has a certain outcome.
// Fault: an outage blocks an agent with its own code before its next step has an attempt.
// Witness: the attempts and the created pods. Verdict: the automatic retry is accepted, the blocked generation cannot
// start the step any more, and the step runs one time. The same retry request again gets the same receipt.
func TestRetryOfAnAgentWithNoStartedStep(t *testing.T) {
	s, p, a, in := runtimeInput(t)
	ctx := context.Background()
	if e := s.BlockActivation(ctx, a, "progression_failed"); e != nil {
		t.Fatal(e)
	}
	blockedRetryDue(t, s)
	if e := drainBlockedRetries(ctx, s); e != nil {
		t.Fatal(e)
	}
	g, e := s.Agent(ctx, a.Scope, "a")
	if e != nil || g.Status != "active" || g.ActiveGeneration != 2 {
		t.Fatal(g.Status, g.Reason, g.ActiveGeneration, e)
	}
	if _, _, e = s.RemoteStepProgress(ctx, a, in); e == nil || p.creates != 0 {
		t.Fatal("the blocked generation started a step", e, p.creates)
	}
	a.Generation = 2
	a.Seal()
	n, e := s.NextInput(ctx, a)
	if e != nil || n.Input.Event.ID != in.Event.ID {
		t.Fatal(n, e)
	}
	if _, pr, e := runtimeStepToEnd(ctx, s, a, n.Input); e != nil || pr.State != runtimewire.Completed || p.creates != 1 {
		t.Fatal(pr, e, p.creates)
	}
	var raw []byte
	var again execution.Retry
	if e = s.pool.QueryRow(ctx, `SELECT request FROM execution_retries`).Scan(&raw); e != nil {
		t.Fatal(e)
	}
	if e = json.Unmarshal(raw, &again); e != nil {
		t.Fatal(e)
	}
	if receipt, e := s.RetryAgent(ctx, a.Scope, "a", again); e != nil || receipt.Generation != 2 {
		t.Fatal("the same retry after the start of the step:", receipt, e)
	}
}
