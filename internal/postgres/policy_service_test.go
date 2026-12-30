package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"go.temporal.io/sdk/worker"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type policyEvaluationBarrier struct {
	*Store
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *policyEvaluationBarrier) RecordDecision(ctx context.Context, in program.Input, out program.Output) (program.Output, error) {
	b.once.Do(func() {
		close(b.reached)
		select {
		case <-b.release:
		case <-ctx.Done():
		}
	})
	return b.Store.RecordDecision(ctx, in, out)
}

// Real Temporal evaluates under revision 1 and pauses before commit. The admitted
// step commits with the revision of its input, and the store holds the generated
// recipient input.
func TestRealPolicyPauseDuringEvaluationHTTPResume(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	k := core.Scope{OrganizationID: "policy-org", ExperimentID: "policy-run"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "b", FromEvent: true}, {Kind: "artifact", FromEvent: true, MediaType: "application/json"}}})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	registerScript(t, s, k, "dormant", program.Script{Version: "scripted/v1", CopyEvent: true})
	auth := httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"owner": {OrganizationID: k.OrganizationID, Subject: "owner", Role: httpapi.Admin}, "reader": {OrganizationID: k.OrganizationID, Subject: "reader", Role: httpapi.Reader}, "foreign": {OrganizationID: "foreign", Subject: "foreign", Role: httpapi.Admin}})
	server := httptest.NewServer(httpapi.NewHandler(s, auth))
	defer server.Close()
	base := "/v1/experiments/policy-run"
	request := func(method, path, token string, raw []byte, want int, out any) {
		t.Helper()
		r, e := http.NewRequestWithContext(ctx, method, server.URL+base+path, bytes.NewReader(raw))
		if e != nil {
			t.Fatal(e)
		}
		r.Header.Set("Authorization", "Bearer "+token)
		res, e := server.Client().Do(r)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		b, e := io.ReadAll(res.Body)
		if e != nil || res.StatusCode != want {
			t.Fatalf("%s %s: %d %s %v", method, path, res.StatusCode, b, e)
		}
		if out != nil {
			if e = json.Unmarshal(b, out); e != nil {
				t.Fatal(e)
			}
		}
	}
	raw := []byte(`{"version":1,"event_id":"original","expected_revision":1,"kind":"input","data":{ "bytes" : "<>&" }}`)
	request("POST", "/agents/a/events", "owner", raw, 202, nil)
	barrier := &policyEvaluationBarrier{Store: s, reached: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(barrier.release) }) }
	defer release()
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(w, &execution.Activities{Store: barrier})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	dispatcher := &execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "policy-worker", Lease: 5 * time.Second}
	if e := dispatcher.Once(ctx); e != nil {
		t.Fatal(e)
	}
	select {
	case <-barrier.reached:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	pause := []byte(`{"operation_id":"pause","idempotency_key":"pause","kind":"update","expected_revision":1,"payload":{"schema_version":1,"type":"policy.patch","pause_new_admission":true}}`)
	request("POST", "/commands", "reader", pause, 403, nil)
	request("POST", "/commands", "foreign", pause, 404, nil)
	// Lose the actual successful HTTP response, then recover the exact revision.
	r, _ := http.NewRequestWithContext(ctx, "POST", server.URL+base+"/commands", bytes.NewReader(pause))
	r.Header.Set("Authorization", "Bearer owner")
	lost := http.Client{Transport: loseHTTPReply{server.Client().Transport}}
	if _, e := lost.Do(r); e == nil {
		t.Fatal("missing reply loss")
	}
	var receipt struct {
		Revision     uint64 `json:"revision"`
		PolicyEffect string `json:"policy_effect"`
	}
	request("POST", "/commands", "owner", pause, 202, &receipt)
	if receipt.Revision != 2 || receipt.PolicyEffect != "policy/v1" {
		t.Fatal(receipt)
	}
	var policy core.Policy
	request("GET", "/policy", "reader", nil, 200, &policy)
	if !policy.Paused || policy.Revision != 2 {
		t.Fatal(policy)
	}
	request("GET", "/policy", "foreign", nil, 404, nil)
	var dormant execution.Agent
	request("GET", "/agents/dormant", "reader", nil, 200, &dormant)
	if dormant.PolicyRevision != 2 || dormant.ObservedRevision != 0 || dormant.ActiveGeneration != 0 {
		t.Fatal(dormant)
	}
	var rev int
	var paused bool
	var count int
	if e := s.pool.QueryRow(ctx, `SELECT revision,paused,(SELECT count(*) FROM outbox) FROM experiments`).Scan(&rev, &paused, &count); e != nil || rev != 2 || !paused || count != 1 {
		t.Fatal(rev, paused, count, e)
	}
	release()
	var aa execution.Activation
	aa = execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	aa.Seal()
	if e := tc.GetWorkflow(ctx, aa.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	var b execution.Agent
	request("GET", "/agents/b", "reader", nil, 200, &b)
	if b.Cursor != 0 || b.NextSequence != 1 || b.Status != "held" {
		t.Fatal(b)
	}
	if e := dispatcher.Once(ctx); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("paused dispatch", e)
	}
	if e := dispatcher.Reconcile(ctx); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("held treated as failed workflow", e)
	}
	var decisionRev uint64
	if e := s.pool.QueryRow(ctx, `SELECT policy_revision FROM agent_decisions WHERE agent='a'`).Scan(&decisionRev); e != nil || decisionRev != 1 {
		t.Fatal(decisionRev, e)
	}
	resume := []byte(`{"operation_id":"resume","idempotency_key":"resume","kind":"update","expected_revision":2,"payload":{"schema_version":1,"type":"policy.patch","pause_new_admission":false}}`)
	request("POST", "/commands", "owner", resume, 202, nil)
	if e := dispatcher.Once(ctx); e != nil {
		t.Fatal(e)
	}
	bb := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "b", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	bb.Seal()
	if e := tc.GetWorkflow(ctx, bb.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	request("GET", "/agents/b", "reader", nil, 200, &b)
	if b.Cursor != 1 || b.ObservedRevision != 3 {
		t.Fatal(b)
	}
	var state []byte
	if e := s.pool.QueryRow(ctx, `SELECT state FROM agent_states WHERE agent='b'`).Scan(&state); e != nil || string(state) != `{ "bytes" : "<>&" }` {
		t.Fatal(string(state), e)
	}
	request("GET", "/agents/dormant", "reader", nil, 200, &dormant)
	if dormant.ObservedRevision != 0 || dormant.ActiveGeneration != 0 {
		t.Fatal(dormant)
	}
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&count); e != nil || count != 2 {
		t.Fatal(count, e)
	}
	request("POST", "/commands", "owner", []byte(`{"operation_id":"lower-agents","idempotency_key":"lower-agents","kind":"update","expected_revision":3,"payload":{"schema_version":1,"type":"policy.patch","limits":{"max_agents":1}}}`), 202, nil)
	var bounds struct {
		Steps int64 `json:"maximum_run_steps"`
		Bytes int64 `json:"maximum_run_artifact_bytes"`
	}
	request("GET", "/execution-limits", "reader", nil, 200, &bounds)
	if bounds.Steps != 4096 || bounds.Bytes != 33554432 {
		t.Fatal("aggregate bound shrank below existing population", bounds)
	}
	t.Log("independent SQL: revision=3, 2 decisions; original spaced bytes survived Temporal and held message; dormant observed_revision=0")
}

type delayedPolicyClose struct {
	*Store
	firstDispatch, releasedDispatch, closed, releasedClose, newNext, releasedNew chan struct{}
	dispatchOnce, closeOnce, newOnce                                             sync.Once
}

func (b *delayedPolicyClose) DispatchAction(ctx context.Context, a execution.Activation) (bool, error) {
	if a.Generation == 1 {
		b.dispatchOnce.Do(func() {
			close(b.firstDispatch)
			select {
			case <-b.releasedDispatch:
			case <-ctx.Done():
			}
		})
	}
	return b.Store.DispatchAction(ctx, a)
}
func (b *delayedPolicyClose) NextInput(ctx context.Context, a execution.Activation) (execution.Next, error) {
	if a.Generation == 2 {
		b.newOnce.Do(func() {
			close(b.newNext)
			select {
			case <-b.releasedNew:
			case <-ctx.Done():
			}
		})
	}
	n, e := b.Store.NextInput(ctx, a)
	if a.Generation == 1 && n.Closed && e == nil {
		b.closeOnce.Do(func() {
			close(b.closed)
			select {
			case <-b.releasedClose:
			case <-ctx.Done():
			}
		})
	}
	return n, e
}

// Delays a successful old close reply until the resumed successor has a real
// running workflow. Old activity retries must never clear successor ownership.
func TestRealPolicyDelayedCloseCannotClearResumedGeneration(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	k := core.Scope{OrganizationID: "o", ExperimentID: "delayed-close"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "original", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{ "original":true }`)}); e != nil {
		t.Fatal(e)
	}
	b := &delayedPolicyClose{Store: s, firstDispatch: make(chan struct{}), releasedDispatch: make(chan struct{}), closed: make(chan struct{}), releasedClose: make(chan struct{}), newNext: make(chan struct{}), releasedNew: make(chan struct{})}
	var d, c, n sync.Once
	releaseD := func() { d.Do(func() { close(b.releasedDispatch) }) }
	releaseC := func() { c.Do(func() { close(b.releasedClose) }) }
	releaseN := func() { n.Do(func() { close(b.releasedNew) }) }
	defer releaseD()
	defer releaseC()
	defer releaseN()
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(w, &execution.Activities{Store: b})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	dispatcher := &execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "policy-close", Lease: 5 * time.Second}
	if e := dispatcher.Once(ctx); e != nil {
		t.Fatal(e)
	}
	await := func(ch chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	await(b.firstDispatch)
	if _, e := s.Accept(ctx, k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
		t.Fatal(e)
	}
	releaseD()
	await(b.closed)
	var active, cursor, generations int
	if e := s.pool.QueryRow(ctx, `SELECT active_generation,consumed_cursor,(SELECT count(*) FROM agent_activations) FROM agent_states`).Scan(&active, &cursor, &generations); e != nil || active != 2 || cursor != 0 || generations != 2 {
		t.Fatal(active, cursor, generations, e)
	}
	if _, e := s.Accept(ctx, k, policyCommand("resume", 2, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)); e != nil {
		t.Fatal(e)
	}
	if e := dispatcher.Once(ctx); e != nil {
		t.Fatal(e)
	}
	await(b.newNext)
	old := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	old.Seal()
	releaseC()
	if e := tc.GetWorkflow(ctx, old.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 3; i++ {
		closed, e := s.NextInput(ctx, old)
		if e != nil || !closed.Closed {
			t.Fatal(closed, e)
		}
	}
	if e := s.pool.QueryRow(ctx, `SELECT active_generation,consumed_cursor,(SELECT count(*) FROM agent_activations) FROM agent_states`).Scan(&active, &cursor, &generations); e != nil || active != 2 || cursor != 0 || generations != 2 {
		t.Fatal("late close changed successor", active, cursor, generations, e)
	}
	next := old
	next.Generation = 2
	next.Seal()
	releaseN()
	if e := tc.GetWorkflow(ctx, next.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	var state []byte
	if e := s.pool.QueryRow(ctx, `SELECT state,consumed_cursor FROM agent_states`).Scan(&state, &cursor); e != nil || cursor != 1 || string(state) != `{ "original":true }` {
		t.Fatal(string(state), cursor, e)
	}
	t.Log("real old close reply delayed until generation2 workflow reached admission; 3 stale retries preserved active2 and exactly 2 activation rows; original event consumed once")
}

// Captures the actual evaluated input before production RecordDecision, then
// exposes the stale proposal's rejection independently of eventual workflow state.
type recipientEvaluationBarrier struct {
	*Store
	evaluated chan program.Input
	release   chan struct{}
	rejected  chan error
	once      sync.Once
}

func (b *recipientEvaluationBarrier) RecordDecision(ctx context.Context, in program.Input, out program.Output) (program.Output, error) {
	first := false
	b.once.Do(func() {
		first = true
		b.evaluated <- in
		select {
		case <-b.release:
		case <-ctx.Done():
		}
	})
	result, e := b.Store.RecordDecision(ctx, in, out)
	if first {
		b.rejected <- e
	}
	return result, e
}

func TestRealPolicyRecipientRevocationDuringEvaluation(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	k := core.Scope{OrganizationID: "policy-org", ExperimentID: "evaluating-revocation"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "revoked", FromEvent: true}, {Kind: "message", Recipient: "allowed", FromEvent: true}}})
	for _, id := range []string{"revoked", "allowed"} {
		registerScript(t, s, k, id, program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", FromEvent: true, MediaType: "application/json"}}})
	}
	original := json.RawMessage(`{ "evaluation" : "<>&" }`)
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "original", ExpectedRevision: 1, Kind: "input", Data: original}); e != nil {
		t.Fatal(e)
	}
	b := &recipientEvaluationBarrier{Store: s, evaluated: make(chan program.Input, 1), release: make(chan struct{}), rejected: make(chan error, 1)}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(b.release) }) }
	defer release()
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(w, &execution.Activities{Store: b})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	dispatcher := &execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "revocation-worker", Lease: 5 * time.Second}
	if e := dispatcher.Once(ctx); e != nil {
		t.Fatal(e)
	}
	var evaluated program.Input
	select {
	case evaluated = <-b.evaluated:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if evaluated.PolicyRevision != 1 || evaluated.Cursor != 0 || evaluated.Event.ID != "original" || !bytes.Equal(evaluated.Event.Data, original) {
		t.Fatal(evaluated)
	}
	var decisions, actions, inputs int
	if e := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_decisions),(SELECT count(*) FROM proposed_actions),(SELECT count(*) FROM agent_inbox WHERE agent<>'a')`).Scan(&decisions, &actions, &inputs); e != nil || decisions != 0 || actions != 0 || inputs != 0 {
		t.Fatal("evaluation barrier not before commit", decisions, actions, inputs, e)
	}
	if r, e := s.Accept(ctx, k, policyCommand("revoke-recipient", 1, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","recipients":["allowed"]}}`)); e != nil || r.Revision != 2 {
		t.Fatal(r, e)
	}
	release()
	select {
	case e := <-b.rejected:
		if !errors.Is(e, core.ErrPolicyChanged) {
			t.Fatal("stale evaluated proposal was not rejected", e)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	a.Seal()
	if e := tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	d, e := s.Decision(ctx, k, "a", evaluated.DecisionID)
	if e != nil || d.Input.PolicyRevision != 2 || d.Input.DecisionID != evaluated.DecisionID || d.Input.ActivationID != evaluated.ActivationID || d.Input.Cursor != 0 || d.Input.Event.ID != "original" {
		t.Fatal("re-evaluation identity/state changed", d, e)
	}
	// Fixed action indices must survive the stale attempt, not create new intents.
	acts, e := s.Actions(ctx, k, "a", 0, 10)
	if e != nil || len(acts) != 2 || acts[0].ID != program.ActionID(evaluated.DecisionID, 0) || acts[1].ID != program.ActionID(evaluated.DecisionID, 1) || acts[0].Status != "fenced" || acts[1].Status != "delivered" {
		t.Fatal(acts, e)
	}
	var senderState []byte
	var revokedInputs, revokedArtifacts, allowedInputs, cursor int
	if e = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_inbox WHERE agent='revoked'),(SELECT count(*) FROM execution_artifacts WHERE agent='revoked'),(SELECT count(*) FROM agent_inbox WHERE agent='allowed'),(SELECT consumed_cursor FROM agent_states WHERE agent='a'),(SELECT state FROM agent_states WHERE agent='a')`).Scan(&revokedInputs, &revokedArtifacts, &allowedInputs, &cursor, &senderState); e != nil || revokedInputs != 0 || revokedArtifacts != 0 || allowedInputs != 1 || cursor != 1 || !bytes.Equal(senderState, original) {
		t.Fatal(revokedInputs, revokedArtifacts, allowedInputs, cursor, e)
	}
	if e = dispatcher.Once(ctx); e != nil {
		t.Fatal(e)
	}
	allowed := a
	allowed.AgentID = "allowed"
	allowed.Seal()
	if e = tc.GetWorkflow(ctx, allowed.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	var content []byte
	if e = s.pool.QueryRow(ctx, `SELECT content FROM execution_artifacts WHERE agent='allowed'`).Scan(&content); e != nil || !bytes.Equal(content, original) {
		t.Fatal("authorized recipient did not produce original output", string(content), e)
	}
	if e = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_decisions WHERE agent='a'),(SELECT count(*) FROM proposed_actions WHERE agent='a'),(SELECT count(*) FROM agent_inbox WHERE agent='allowed')`).Scan(&decisions, &actions, &inputs); e != nil || decisions != 1 || actions != 2 || inputs != 1 {
		t.Fatal("retry duplicated logical identity", decisions, actions, inputs, e)
	}
	t.Logf("evaluated revision1 rejected after recipient revocation; decision %s committed once under revision2; action0 fenced/no revoked input or output, action1 delivered once and allowed recipient published exact bytes", evaluated.DecisionID)
}
