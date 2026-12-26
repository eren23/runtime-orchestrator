package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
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

type dispatchBarrier struct {
	*Store
	reached chan struct{}
	once    sync.Once
}

func (s *dispatchBarrier) DispatchAction(ctx context.Context, a execution.Activation) (bool, error) {
	var pending bool
	e := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND state='pending')`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&pending)
	if e != nil {
		return false, e
	}
	if pending {
		s.once.Do(func() { close(s.reached) })
		<-ctx.Done()
		return false, ctx.Err()
	}
	return s.Store.DispatchAction(ctx, a)
}

type loseHTTPReply struct{ base http.RoundTripper }

func (l loseHTTPReply) RoundTrip(r *http.Request) (*http.Response, error) {
	res, e := l.base.RoundTrip(r)
	if e != nil {
		return res, e
	}
	io.Copy(io.Discard, res.Body)
	res.Body.Close()
	return nil, errors.New("injected lost accepted HTTP reply")
}
func TestRealPublicBridgeWorkerRestartAndReplyLoss(t *testing.T) {
	for _, mode := range []string{"worker_recreation", "process_kill", "cancel_before_dispatch"} {
		t.Run(mode, func(t *testing.T) { realPublicBridge(t, mode) })
	}
}
func realPublicBridge(t *testing.T, mode string) {
	address := os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("Temporal missing: public execution not verified")
	}
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	s.cell = fmt.Sprintf("bridge-%d", time.Now().UnixNano())
	tc, e := client.DialContext(ctx, client.Options{HostPort: address})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(tc.Close)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()
		rows, e := s.pool.Query(cleanup, `SELECT intent FROM agent_activations`)
		if e != nil {
			t.Error(e)
			return
		}
		var ids []string
		for rows.Next() {
			var b []byte
			rows.Scan(&b)
			var a execution.Activation
			json.Unmarshal(b, &a)
			ids = append(ids, a.ID())
		}
		rows.Close()
		for _, id := range ids {
			tc.TerminateWorkflow(cleanup, id, "", "test cleanup")
			_, e = tc.WorkflowService().DeleteWorkflowExecution(cleanup, &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "default", WorkflowExecution: &common.WorkflowExecution{WorkflowId: id}})
			if e != nil {
				t.Error(e)
			}
		}
	})
	auth := httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"owner": {OrganizationID: "org", Subject: "owner", Role: httpapi.Admin}, "foreign": {OrganizationID: "foreign", Subject: "foreign", Role: httpapi.Admin}, "reader": {OrganizationID: "org", Subject: "reader", Role: httpapi.Reader}})
	server := httptest.NewServer(httpapi.NewHandler(s, auth))
	defer server.Close()
	request := func(method, path, token string, body any, want int, out any) {
		t.Helper()
		b, _ := json.Marshal(body)
		r, e := http.NewRequestWithContext(ctx, method, server.URL+path, bytes.NewReader(b))
		if e != nil {
			t.Fatal(e)
		}
		r.Header.Set("Authorization", "Bearer "+token)
		res, e := server.Client().Do(r)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		data, _ := io.ReadAll(res.Body)
		if res.StatusCode != want {
			t.Fatalf("%s %s: %d %s", method, path, res.StatusCode, data)
		}
		if want == 200 && (strings.Contains(path, "/decisions?") || strings.HasSuffix(path, "/decisions") || strings.Contains(path, "/actions?") || strings.HasSuffix(path, "/actions")) {
			if len(data) > 512*1024 || bytes.Contains(data, []byte(`"answer"`)) || bytes.Contains(data, []byte(`"Input"`)) || bytes.Contains(data, []byte(`"Content"`)) {
				t.Fatal("unbounded or content-bearing list", path)
			}
		}
		if want == 200 && strings.Contains(path, "/artifacts/") {
			if res.Header.Get("X-Content-Type-Options") != "nosniff" || res.Header.Get("Content-Disposition") != "attachment" || res.Header.Get("Content-Type") != "application/json" {
				t.Fatal("unsafe artifact response headers", res.Header)
			}
		}
		if out != nil {
			if e = json.Unmarshal(data, out); e != nil {
				t.Fatal(e)
			}
		}
	}
	base := "/v1/experiments/run"
	request("POST", "/v1/experiments", "owner", map[string]any{"id": "run", "budget": map[string]int{"tokens": 0, "micros": 0}}, 201, nil)
	scripts := map[string]program.Script{"a": {Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "b", FromEvent: true}, {Kind: "finish"}}}, "b": {Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", FromEvent: true, MediaType: "application/json"}, {Kind: "finish"}}}}
	for _, id := range []string{"a", "b"} {
		p := scripts[id]
		reg := execution.Registration{Version: 1, OperationID: id, IdempotencyKey: id, ExpectedRevision: 1, AgentID: id, Program: p, InitialState: json.RawMessage(`{}`)}
		if id == "a" {
			raw, _ := json.Marshal(reg)
			r, _ := http.NewRequestWithContext(ctx, "POST", server.URL+base+"/agents", bytes.NewReader(raw))
			r.Header.Set("Authorization", "Bearer owner")
			lost := http.Client{Transport: loseHTTPReply{base: server.Client().Transport}}
			if _, e = lost.Do(r); e == nil {
				t.Fatal("registration reply fault missing")
			}
		}
		var first, again execution.Receipt
		request("POST", base+"/agents", "owner", reg, 202, &first)
		request("POST", base+"/agents", "owner", reg, 202, &again)
		if first != again {
			t.Fatal(first, again)
		}
		reg.InitialState = json.RawMessage(`{"changed":true}`)
		request("POST", base+"/agents", "owner", reg, 409, nil)
	}
	request("GET", base+"/agents/a", "foreign", nil, 404, nil)
	request("GET", base+"/agents/a", "reader", nil, 200, nil)
	event := execution.Submission{Version: 1, EventID: "start", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{"answer":42}`)}
	request("POST", base+"/agents/a/events", "foreign", event, 404, nil)
	request("POST", base+"/agents/a/events", "reader", event, 403, nil)
	b, _ := json.Marshal(event)
	r, _ := http.NewRequestWithContext(ctx, "POST", server.URL+base+"/agents/a/events", bytes.NewReader(b))
	r.Header.Set("Authorization", "Bearer owner")
	lost := http.Client{Transport: loseHTTPReply{base: server.Client().Transport}}
	if _, e = lost.Do(r); e == nil {
		t.Fatal("fault not injected")
	}
	request("POST", base+"/agents/a/events", "owner", map[string]any{"version": 1, "event_id": "unknown", "expected_revision": 1, "kind": "input", "data": map[string]int{}, "organization_id": "foreign"}, 400, nil)
	request("POST", base+"/agents/a/events", "owner", map[string]any{"version": 1, "event_id": "../bad", "expected_revision": 1, "kind": "input", "data": map[string]int{}}, 400, nil)
	var accepted execution.Receipt
	request("POST", base+"/agents/a/events", "owner", event, 202, &accepted)
	changed := event
	changed.Data = json.RawMessage(`{"changed":true}`)
	request("POST", base+"/agents/a/events", "owner", changed, 409, nil)
	gate := &dispatchBarrier{Store: s, reached: make(chan struct{})}
	var stopFirst func()
	var committed <-chan struct{}
	if mode == "worker_recreation" {
		w1 := newSchedulingTestWorker(tc, s.cell, worker.Options{WorkerStopTimeout: time.Second})
		execution.Register(w1, &execution.Activities{Store: gate})
		if e = w1.Start(); e != nil {
			t.Fatal(e)
		}
		var once sync.Once
		stopFirst = func() { once.Do(w1.Stop) }
		committed = gate.reached
	} else {
		child := startWorkerProcess(t, ctx, dsn, s.cell, address, true)
		stopFirst = child.stop
		committed = child.committed
	}
	defer stopFirst()
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "first", Lease: 3 * time.Second}
	if e = d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	select {
	case <-committed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var decisions, inbox, artifacts int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions WHERE agent='a'`).Scan(&decisions); e != nil || decisions != 1 {
		t.Fatal(decisions, e)
	}
	s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&inbox)
	s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_artifacts`).Scan(&artifacts)
	if inbox != 0 || artifacts != 0 {
		t.Fatal("dispatch happened before restart", inbox, artifacts)
	}
	if mode == "cancel_before_dispatch" {
		request("POST", base+"/commands", "owner", map[string]any{"operation_id": "cancel", "idempotency_key": "cancel", "kind": "cancel", "expected_revision": 1, "payload": map[string]string{}}, 202, nil)
	}
	stopFirst()
	reopened, e := OpenForCell(ctx, dsn, s.cell, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	bindFixtureRecovery(t, reopened)
	if mode == "worker_recreation" {
		w2 := newSchedulingTestWorker(tc, s.cell, worker.Options{WorkerStopTimeout: time.Second})
		execution.Register(w2, &execution.Activities{Store: reopened})
		if e = w2.Start(); e != nil {
			t.Fatal(e)
		}
		defer w2.Stop()
	} else {
		replacement := startWorkerProcess(t, ctx, dsn, s.cell, address, false)
		defer replacement.stop()
	}
	d.Store = reopened
	d.Owner = "replacement"
	a := execution.Activation{SchedulingVersion: 1, Scope: core.Scope{OrganizationID: "org", ExperimentID: "run"}, AgentID: "a", Generation: accepted.Generation, CellID: s.cell, RoutingGeneration: 1}
	a.Seal()
	if e = tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	if mode == "cancel_before_dispatch" {
		var pending, blocked int
		if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&inbox); e != nil || inbox != 0 {
			t.Fatal(inbox, e)
		}
		if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_artifacts`).Scan(&artifacts); e != nil || artifacts != 0 {
			t.Fatal(artifacts, e)
		}
		if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM proposed_actions WHERE state='pending'`).Scan(&pending); e != nil || pending != 0 {
			t.Fatal(pending, e)
		}
		if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM proposed_actions WHERE state='fenced'`).Scan(&blocked); e != nil || blocked != 2 {
			t.Fatal(blocked, e)
		}
		var g execution.Agent
		request("GET", base+"/agents/a", "owner", nil, 200, &g)
		if g.Status != "blocked" || g.Reason != "cancelled" {
			t.Fatal(g)
		}
		t.Log("SIGKILL/replacement + cancellation witness: original decision retained; two fenced actions; zero recipient inbox/artifacts")
		return
	}
	// Durable recipient wakeup is claimed after the sender worker recreation.
	if e = d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	recipient := a
	recipient.AgentID = "b"
	recipient.Seal()
	if e = tc.GetWorkflow(ctx, recipient.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	request("POST", base+"/agents/a/events", "owner", event, 202, nil)
	var page struct {
		Decisions []execution.Decision `json:"decisions"`
	}
	request("GET", base+"/agents/b/decisions", "owner", nil, 200, &page)
	if len(page.Decisions) != 1 {
		t.Fatal(page)
	}
	var detail struct {
		Output struct {
			Actions []struct {
				ID string `json:"action_id"`
			} `json:"actions"`
		} `json:"output"`
	}
	request("GET", base+"/agents/b/decisions/"+page.Decisions[0].ID, "owner", nil, 200, &detail)
	request("GET", base+"/agents/b/decisions/"+page.Decisions[0].ID, "foreign", nil, 404, nil)
	artifactID := detail.Output.Actions[0].ID
	request("GET", base+"/agents/b/actions/"+artifactID, "owner", nil, 200, nil)
	request("GET", base+"/agents/b/actions/"+artifactID, "foreign", nil, 404, nil)
	request("GET", base+"/agents/b/actions?limit=1&cursor=0", "reader", nil, 200, nil)
	request("GET", base+"/agents/b/actions?limit=101", "reader", nil, 400, nil)
	request("GET", base+"/agents/b/decisions?cursor=foreign", "reader", nil, 400, nil)
	request("GET", base+"/agents/b/decisions?limit=1", "foreign", nil, 404, nil)
	newEvent := event
	newEvent.EventID = "after-finish"
	request("POST", base+"/agents/b/events", "owner", newEvent, 403, nil)
	var artifact execution.Artifact
	request("GET", base+"/artifacts/"+artifactID, "owner", nil, 200, &artifact)
	if string(artifact.Content) != `{"answer":42}` || artifact.Digest != program.Digest(artifact.Content) {
		t.Fatal(artifact)
	}
	request("GET", base+"/artifacts/"+artifactID, "foreign", nil, 404, nil)
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions); e != nil || decisions != 2 {
		t.Fatal(decisions, e)
	}
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&inbox); e != nil || inbox != 1 {
		t.Fatal(inbox, e)
	}
	if e = d.Deliver(ctx, a); e != nil {
		t.Fatal("closed DB tombstone rejected", e)
	}
	if mode == "worker_recreation" {
		if _, e = s.pool.Exec(ctx, `UPDATE execution_artifacts SET content='corrupted' WHERE artifact=$1`, artifact.ID); e != nil {
			t.Fatal(e)
		}
		request("GET", base+"/artifacts/"+artifactID, "owner", nil, 409, nil)
	}
	t.Logf("real HTTP/PG/Temporal witness: decisions=%d recipient_inputs=%d artifact=%s bytes=%d sha256=%s", decisions, inbox, artifact.ID, artifact.Size, artifact.Digest)
}
