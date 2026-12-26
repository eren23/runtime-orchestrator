package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

type providerHTTP struct {
	url  string
	http *http.Client
}

func (p providerHTTP) call(ctx context.Context, op string, in any) (runtimewire.Object, error) {
	var o runtimewire.Object
	b, _ := json.Marshal(in)
	r, _ := http.NewRequestWithContext(ctx, "POST", p.url+"/"+op, bytes.NewReader(b))
	res, e := p.http.Do(r)
	if e != nil {
		return o, e
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return o, runtimewire.ErrUnknown
	}
	e = json.NewDecoder(res.Body).Decode(&o)
	return o, e
}
func (p providerHTTP) Create(c context.Context, r runtimewire.Placement) (runtimewire.Object, error) {
	return p.call(c, "create", r)
}
func (p providerHTTP) Inspect(c context.Context, r runtimewire.Placement) (runtimewire.Object, error) {
	return p.call(c, "inspect", r)
}
func (p providerHTTP) Delete(c context.Context, r runtimewire.Placement, o runtimewire.Object) (runtimewire.Object, error) {
	return p.call(c, "delete", struct {
		Placement runtimewire.Placement
		Object    runtimewire.Object
	}{r, o})
}
func TestRealPublicOCIRunnerOutcome(t *testing.T) {
	for _, mode := range []string{"message", "gateway", "restart"} {
		t.Run(mode, func(t *testing.T) { realPublicOCI(t, mode) })
	}
}
func realPublicOCI(t *testing.T, mode string) {
	address := os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("Temporal required")
	}
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	s.cell = fmt.Sprintf("oci-%d", time.Now().UnixNano())
	p := &runtimeProvider{t: t, s: s, lost: true, live: true}
	p.launch.gateway = mode == "gateway"
	gateway := &gatewayFixture{}
	gs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q runtimewire.GatewayRequest
		if json.NewDecoder(r.Body).Decode(&q) != nil || q.Deadline == nil {
			http.Error(w, "bad", 400)
			return
		}
		var result runtimewire.GatewayResult
		var err error
		if r.URL.Path == "/v2/Invoke" {
			var recorded, authorized int
			if e := s.pool.QueryRow(r.Context(), `SELECT count(*) FROM proposed_actions WHERE action=$1 AND state='pending'`, q.Action).Scan(&recorded); e != nil {
				t.Error(e)
			}
			if e := s.pool.QueryRow(r.Context(), `SELECT count(*) FROM effects WHERE operation=$1 AND state='dispatched'`, q.Key).Scan(&authorized); e != nil {
				t.Error(e)
			}
			if recorded != 1 || authorized != 1 {
				t.Error("external invocation before durable intent/authority", recorded, authorized)
			}
			result, err = gateway.Invoke(r.Context(), q)
		} else {
			result, err = gateway.Lookup(r.Context(), q)
		}
		if err != nil {
			http.Error(w, "lost", 503)
			return
		}
		json.NewEncoder(w).Encode(runtimewire.GatewayProgress{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed, Deadline: *q.Deadline}, Result: result})
	}))
	defer gs.Close()
	// Agent a is on progress version 1, so its gateway is on progress version 1 too.
	if e := s.ConfigureGateways(context.Background(), []runtimewire.GatewayConfig{{ProgressVersion: 1, ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Reconcile: true, Transport: runtimewire.GatewayHTTP{URL: gs.URL, HTTP: gs.Client(), Credential: "fixture"}}}); e != nil {
		t.Fatal(e)
	}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req runtimewire.Placement
		var o runtimewire.Object
		var e error
		if r.URL.Path == "/delete" {
			var d struct {
				Placement runtimewire.Placement
				Object    runtimewire.Object
			}
			json.NewDecoder(r.Body).Decode(&d)
			o, e = p.Delete(r.Context(), d.Placement, d.Object)
		} else {
			json.NewDecoder(r.Body).Decode(&req)
			if r.URL.Path == "/create" {
				o, e = p.Create(r.Context(), req)
			} else {
				o, e = p.Inspect(r.Context(), req)
			}
		}
		if e != nil {
			http.Error(w, "lost", 503)
			return
		}
		json.NewEncoder(w).Encode(o)
	}))
	defer provider.Close()
	cfg := testRuntimeConfig(p)
	cfg.Provider = providerHTTP{provider.URL, provider.Client()}
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	auth := httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"owner": {OrganizationID: "org", Subject: "owner", Role: httpapi.Admin}, "foreign": {OrganizationID: "foreign", Subject: "other", Role: httpapi.Admin}})
	api := httptest.NewServer(httpapi.NewHandler(s, auth))
	defer api.Close()
	request := func(method, path, token string, body any, want int) []byte {
		t.Helper()
		b, _ := json.Marshal(body)
		r, _ := http.NewRequestWithContext(ctx, method, api.URL+path, bytes.NewReader(b))
		r.Header.Set("Authorization", "Bearer "+token)
		res, e := api.Client().Do(r)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		b, _ = io.ReadAll(res.Body)
		if res.StatusCode != want {
			t.Fatalf("%s %s: %d %s", method, path, res.StatusCode, b)
		}
		return b
	}
	base := "/v1/experiments/run"
	request("POST", "/v1/experiments", "owner", map[string]any{"id": "run", "budget": map[string]int{"micros": 20, "tokens": 0}}, 201)
	catalog := request("GET", base+"/execution-pools", "owner", nil, 200)
	if !bytes.Contains(catalog, []byte(`"pool_id":"p"`)) || bytes.Contains(catalog, []byte(provider.URL)) || bytes.Contains(catalog, []byte("Credential")) {
		t.Fatal(string(catalog))
	}
	request("GET", base+"/execution-pools", "foreign", nil, 404)
	programs := map[string]program.Script{"a": {Version: "oci-step/v1", OCI: &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}}, "b": {Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", FromEvent: true, MediaType: "application/json"}, {Kind: "finish"}}}}
	for _, id := range []string{"a", "b"} {
		r := execution.Registration{Version: 1, OperationID: id, IdempotencyKey: id, ExpectedRevision: 1, AgentID: id, Program: programs[id], InitialState: []byte(`{}`)}
		if id == "a" {
			r.ProgressVersion = 1
		}
		request("POST", base+"/agents", "owner", r, 202)
		request("POST", base+"/agents", "owner", r, 202)
	}
	revision := uint64(1)
	if mode == "gateway" {
		request("POST", base+"/commands", "owner", map[string]any{"operation_id": "gateway-grant", "idempotency_key": "gateway-grant", "kind": "update", "expected_revision": 1, "payload": map[string]any{"schema_version": 1, "type": "policy.patch", "agent": map[string]any{"id": "a", "gateway_targets": []string{"model"}, "gateway_uses": 1}}}, 202)
		revision = 2
	}
	request("POST", base+"/agents/a/events", "owner", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: revision, Kind: "start", Data: []byte(`{"answer":42}`)}, 202)
	tc, e := client.DialContext(ctx, client.Options{HostPort: address})
	if e != nil {
		t.Fatal(e)
	}
	defer tc.Close()
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{WorkerStopTimeout: time.Second})
	var runtimeStore execution.RuntimeStore = s
	barrier := &runtimeResultBarrier{Store: s, reached: make(chan struct{})}
	if mode == "restart" {
		runtimeStore = barrier
	}
	execution.Register(w, &execution.Activities{Store: runtimeStore})
	if e = w.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() { w.Stop() }()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, id := range []string{"a", "b"} {
			a := publicActivation(s, id)
			tc.TerminateWorkflow(cleanup, a.ID(), "", "fixture cleanup")
			_, e := tc.WorkflowService().DeleteWorkflowExecution(cleanup, &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "default", WorkflowExecution: &common.WorkflowExecution{WorkflowId: a.ID()}})
			if e != nil {
				t.Error(e)
			}
		}
	}()
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "fixture", Lease: 3 * time.Second}
	for _, id := range []string{"a", "b"} {
		if e = d.Once(ctx); e != nil {
			t.Fatal(e)
		}
		if id == "a" && mode == "restart" {
			select {
			case <-barrier.reached:
			case <-time.After(5 * time.Second):
				t.Fatal("result seam not reached")
			}
			var receipts, decisions int
			if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE result IS NOT NULL`).Scan(&receipts); e != nil {
				t.Fatal(e)
			}
			s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions)
			if receipts != 1 || decisions != 0 {
				t.Fatal("result seam witness", receipts, decisions)
			}
			w.Stop()
			reopened, e := OpenForCell(ctx, dsn, s.cell, 1)
			if e != nil {
				t.Fatal(e)
			}
			defer reopened.Close()
			bindFixtureRecovery(t, reopened)
			if e = reopened.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
				t.Fatal(e)
			}
			w = newSchedulingTestWorker(tc, s.cell, worker.Options{WorkerStopTimeout: time.Second})
			execution.Register(w, &execution.Activities{Store: reopened})
			if e = w.Start(); e != nil {
				t.Fatal(e)
			}
		}
		a := publicActivation(s, id)
		if e = tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
			t.Fatal(e)
		}
	}
	var artifact string
	var attempts, decisions int
	if e = s.pool.QueryRow(ctx, `SELECT artifact FROM execution_artifacts`).Scan(&artifact); e != nil {
		t.Fatal(e)
	}
	s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts`).Scan(&attempts)
	s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions)
	var got execution.Artifact
	if e = json.Unmarshal(request("GET", base+"/artifacts/"+artifact, "owner", nil, 200), &got); e != nil {
		t.Fatal(e)
	}
	want := `{"answer":42}`
	if mode == "gateway" {
		want = ` {"reply":42} `
		if gateway.calls != 1 || gateway.lookups != 1 {
			t.Fatal(gateway.calls, gateway.lookups)
		}
	}
	if string(got.Content) != want || got.Digest != program.Digest(got.Content) || attempts != 1 || decisions != 2 || p.creates != 1 || p.launch.calls != 1 {
		t.Fatal(got, attempts, decisions, p.creates, p.launch.calls)
	}
	t.Logf("independent witnesses: attempts=%d decisions=%d provider_creates=%d injected_launches=%d artifact=%s digest=%s", attempts, decisions, p.creates, p.launch.calls, artifact, got.Digest)
}

type runtimeResultBarrier struct {
	*Store
	reached chan struct{}
	once    sync.Once
}

// RemoteStepProgress stops the step at the seam after its result is durable and before its decision.
func (s *runtimeResultBarrier) RemoteStepProgress(ctx context.Context, a execution.Activation, in program.Input) (program.Output, runtimewire.Progress, error) {
	out, p, e := s.Store.RemoteStepProgress(ctx, a, in)
	if e != nil || p.State != runtimewire.Completed {
		return out, p, e
	}
	s.once.Do(func() { close(s.reached) })
	<-ctx.Done()
	return out, p, ctx.Err()
}

// publicActivation is the activation of agent a (progress version 1) or agent b (progress version 0).
func publicActivation(s *Store, id string) execution.Activation {
	a := execution.Activation{SchedulingVersion: 1, Scope: core.Scope{OrganizationID: "org", ExperimentID: "run"}, AgentID: id, Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	if id == "a" {
		a.ProgressVersion = 1
	}
	a.Seal()
	return a
}
