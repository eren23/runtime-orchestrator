package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func activationServices(t *testing.T) (*Store, string, context.Context, client.Client) {
	t.Helper()
	address := os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("Temporal missing: activation service scenarios unverified")
	}
	s, dsn := database(t)
	s.cell = fmt.Sprintf("activation-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
	t.Cleanup(cancel)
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
			if e = rows.Scan(&b); e != nil {
				t.Error(e)
				break
			}
			var a execution.Activation
			if e = json.Unmarshal(b, &a); e != nil {
				t.Error(e)
				break
			}
			ids = append(ids, a.ID())
		}
		rows.Close()
		for _, id := range ids {
			tc.TerminateWorkflow(cleanup, id, "", "test cleanup")
			_, e = tc.WorkflowService().DeleteWorkflowExecution(cleanup, &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "default", WorkflowExecution: &common.WorkflowExecution{WorkflowId: id}})
			var absent *serviceerror.NotFound
			if e != nil && !errors.As(e, &absent) {
				t.Error(e)
			}
		}
	})
	return s, dsn, ctx, tc
}

type lostActivationClient struct {
	client.Client
	failDescription bool
	starts          int
}

func (c *lostActivationClient) ExecuteWorkflow(ctx context.Context, o client.StartWorkflowOptions, w interface{}, args ...interface{}) (client.WorkflowRun, error) {
	c.starts++
	r, e := c.Client.ExecuteWorkflow(ctx, o, w, args...)
	if e == nil {
		return r, errors.New("accepted start reply lost")
	}
	return r, e
}
func (c *lostActivationClient) DescribeWorkflowExecution(ctx context.Context, id, run string) (*workflowservice.DescribeWorkflowExecutionResponse, error) {
	if c.failDescription {
		return nil, errors.New("description unavailable")
	}
	return c.Client.DescribeWorkflowExecution(ctx, id, run)
}
func TestRealActivationLostStartLeaseTerminalAndRetry(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{"x":1}`)})
	claim, e := s.ClaimActivation(ctx, s.cell, 1, "old", time.Second)
	if e != nil {
		t.Fatal(e)
	}
	lost := &lostActivationClient{Client: tc, failDescription: true}
	d := execution.Dispatcher{Store: s, Client: lost, CellID: s.cell, RoutingGeneration: 1, Owner: "old", Lease: time.Second}
	if e = d.Deliver(ctx, claim.Activation); e == nil {
		t.Fatal("lost start incorrectly acknowledged")
	}
	desc, e := tc.DescribeWorkflowExecution(ctx, claim.Activation.ID(), "")
	if e != nil {
		t.Fatal(e)
	}
	run := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	if _, e = s.pool.Exec(ctx, `UPDATE agent_wakeups SET ready_at=clock_timestamp()-interval '1 second'`); e != nil {
		t.Fatal(e)
	}
	replacement, e := s.ClaimActivation(ctx, s.cell, 1, "new", time.Second)
	if e != nil {
		t.Fatal(e)
	}
	d.Client = tc
	if e = d.Deliver(ctx, replacement.Activation); e != nil {
		t.Fatal(e)
	}
	if e = s.AckActivation(ctx, claim); !errors.Is(e, core.ErrConflict) {
		t.Fatal("stale ack accepted", e)
	}
	if e = s.AckActivation(ctx, replacement); e != nil {
		t.Fatal(e)
	}
	again, e := tc.DescribeWorkflowExecution(ctx, claim.Activation.ID(), "")
	if e != nil || again.GetWorkflowExecutionInfo().GetExecution().GetRunId() != run {
		t.Fatal("duplicate start", e)
	}
	if e = tc.TerminateWorkflow(ctx, claim.Activation.ID(), "", "intentional terminal failure"); e != nil {
		t.Fatal(e)
	}
	s.pool.Exec(ctx, `UPDATE agent_activations SET check_at=clock_timestamp()-interval '1 second'`)
	d.Client = lost
	if e = d.Reconcile(ctx); e == nil {
		t.Fatal("ambiguous describe accepted")
	}
	g, e := s.Agent(ctx, k, "a")
	if e != nil || g.Status != "active" {
		t.Fatal(g, e)
	}
	s.pool.Exec(ctx, `UPDATE agent_activations SET check_at=clock_timestamp()-interval '1 second'`)
	d.Client = tc
	if e = d.Reconcile(ctx); e != nil {
		t.Fatal(e)
	}
	g, e = s.Agent(ctx, k, "a")
	if e != nil || g.Status != "blocked" || g.Reason != "workflow_terminal" {
		t.Fatal(g, e)
	}
	receipt, e := s.RetryAgent(ctx, k, "a", execution.Retry{Version: 1, OperationID: "retry", IdempotencyKey: "retry", ExpectedRevision: 1, ExpectedGeneration: 1})
	if e != nil || receipt.Generation != 2 {
		t.Fatal(receipt, e)
	}
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(w, &execution.Activities{Store: s})
	if e = w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	if e = d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	next := claim.Activation
	next.Generation = 2
	next.Seal()
	if e = tc.GetWorkflow(ctx, next.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	// Remove retained history explicitly; the durable tombstone prevents even an
	// attempted start. This is a missing-history seam, not retention qualification.
	if _, e = tc.WorkflowService().DeleteWorkflowExecution(ctx, &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "default", WorkflowExecution: &common.WorkflowExecution{WorkflowId: next.ID()}}); e != nil {
		t.Fatal(e)
	}
	unavailable := &lostActivationClient{Client: tc, failDescription: true}
	d.Client = unavailable
	if e = d.Deliver(ctx, next); e != nil {
		t.Fatal(e)
	}
	if unavailable.starts != 0 {
		t.Fatal("closed generation attempted restart without history", unavailable.starts)
	}
}
func TestRealActivationTwoCellsAndContinueAsNew(t *testing.T) {
	base, dsn, ctx, tc := activationServices(t)
	cells := []string{base.cell + "a", base.cell + "b"}
	var stores []*Store
	var acts []execution.Activation
	for _, cell := range cells {
		s, e := OpenForCell(ctx, dsn, cell, 1)
		if e != nil {
			t.Fatal(e)
		}
		defer s.Close()
		bindFixtureRecovery(t, s)
		stores = append(stores, s)
		k := core.Scope{OrganizationID: "o", ExperimentID: cell}
		if _, e = s.Create(ctx, k, core.Budget{}); e != nil {
			t.Fatal(e)
		}
		registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
		for i := 0; i < 18; i++ {
			_, e = s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: fmt.Sprint(i), Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(fmt.Sprintf(`{"step":%d}`, i))})
			if e != nil {
				t.Fatal(e)
			}
		}
		a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: cell, RoutingGeneration: 1}
		a.Seal()
		acts = append(acts, a)
		d := execution.Dispatcher{Store: s, Client: tc, CellID: cell, RoutingGeneration: 1, Owner: cell, Lease: 3 * time.Second}
		if e = d.Once(ctx); e != nil {
			t.Fatal(e)
		}
	}
	for i, cell := range cells {
		before, e := tc.DescribeWorkflowExecution(ctx, acts[i].ID(), "")
		if e != nil {
			t.Fatal(e)
		}
		firstRun := before.GetWorkflowExecutionInfo().GetExecution().GetRunId()
		w := newSchedulingTestWorker(tc, cell, worker.Options{})
		execution.Register(w, &execution.Activities{Store: stores[i]})
		if e = w.Start(); e != nil {
			t.Fatal(e)
		}
		defer w.Stop()
		if e = tc.GetWorkflow(ctx, acts[i].ID(), "").Get(ctx, nil); e != nil {
			t.Fatal(e)
		}
		g, e := stores[i].Agent(ctx, acts[i].Scope, "a")
		if e != nil || g.Cursor != 18 || g.ActiveGeneration != 0 || string(g.State) != `{"step":17}` {
			t.Fatal(g, e)
		}
		ds, e := stores[i].Decisions(ctx, acts[i].Scope, "a", 0, 100)
		if e != nil || len(ds) != 18 {
			t.Fatal(len(ds), e)
		}
		for j, d := range ds {
			if d.ID != program.DecisionID(acts[i].ID(), uint64(j)) {
				t.Fatal("rollover changed ID", j, d.ID)
			}
		}
		history := tc.GetWorkflowHistory(ctx, acts[i].ID(), firstRun, false, 0)
		found := false
		for history.HasNext() {
			event, e := history.Next()
			if e != nil {
				t.Fatal(e)
			}
			if attr := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); attr != nil {
				var actual execution.Activation
				if e = converter.GetDefaultDataConverter().FromPayloads(attr.Input, &actual); e != nil || actual != acts[i] {
					t.Fatal(actual, e)
				}
				found = true
			}
		}
		if !found {
			t.Fatal("real continue-as-new history absent")
		}
		if i == 0 {
			g, e := stores[1].Agent(ctx, acts[1].Scope, "a")
			if e != nil || g.Cursor != 0 {
				t.Fatal("foreign cell progressed", g, e)
			}
		}
	}
}

func TestRealTwoAgentLoopExhausts(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	k := core.Scope{OrganizationID: "o", ExperimentID: "loop"}
	l := execution.DefaultLimits()
	l.Steps = 3
	if _, e := s.CreateExecution(ctx, k, core.Budget{}, l); e != nil {
		t.Fatal(e)
	}
	for _, id := range []string{"a", "b"} {
		to := "a"
		if id == "a" {
			to = "b"
		}
		registerScript(t, s, k, id, program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: to, FromEvent: true}}})
	}
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(w, &execution.Activities{Store: s})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "loop", Lease: 3 * time.Second}
	for i := 0; i < 6; i++ {
		id := "a"
		if i%2 == 1 {
			id = "b"
		}
		g, e := s.Agent(ctx, k, id)
		if e != nil {
			t.Fatal(e)
		}
		a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: id, Generation: g.ActiveGeneration, CellID: s.cell, RoutingGeneration: 1}
		a.Seal()
		if e = d.Once(ctx); e != nil {
			t.Fatal(e)
		}
		if e = tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
			t.Fatal(e)
		}
	}
	if e := d.Once(ctx); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("loop produced work beyond limit", e)
	}
	var decisions int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions); e != nil || decisions != 6 {
		t.Fatal(decisions, e)
	}
	actions, e := s.Actions(ctx, k, "b", 0, 10)
	if e != nil || len(actions) != 3 || actions[2].Reason != "recipient_capacity_exhausted" {
		t.Fatal(actions, e)
	}
}

// maintainBlockedRetries runs the maintenance loop of the dispatcher for 5 s, which gives each lane two calls.
func maintainBlockedRetries(t *testing.T, ctx context.Context, s *Store, d *execution.Dispatcher) {
	t.Helper()
	blockedRetryDue(t, s)
	pass, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	d.RunMaintenance(pass)
}

// The maintenance loop sends one retry for an activation that a workflow blocked as progression_failed.
// The retry is an ordinary RetryAgent call with a fixed identity, so the fence of the manual route holds.
func TestMaintenanceRetriesProgressionFailedOnce(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{"x":1}`)})
	// The first generation started, read its input and then failed a step. No workflow runs for it.
	claim, e := s.ClaimActivation(ctx, s.cell, 1, "worker", 3*time.Second)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.AckActivation(ctx, claim); e != nil {
		t.Fatal(e)
	}
	old := claim.Activation
	n, e := s.NextInput(ctx, old)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.BlockActivation(ctx, old, "progression_failed"); e != nil {
		t.Fatal(e)
	}
	d := &execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "worker", Lease: 3 * time.Second}
	maintainBlockedRetries(t, ctx, s, d)
	g, e := s.Agent(ctx, k, "a")
	if e != nil || g.Status != "active" || g.ActiveGeneration != 2 {
		t.Fatalf("no automatic retry after the maintenance pass: status=%s reason=%s generation=%d error=%v", g.Status, g.Reason, g.ActiveGeneration, e)
	}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: json.RawMessage(`{}`)}); !errors.Is(e, core.ErrConflict) {
		t.Fatal("the blocked generation committed", e)
	}
	receipt, e := s.RetryAgent(ctx, k, "a", execution.Retry{Version: 1, OperationID: "auto-retry-1", IdempotencyKey: "auto-retry-1", ExpectedRevision: 1, ExpectedGeneration: 1})
	if e != nil || receipt.Generation != 2 || receipt.ID != "auto-retry-1" {
		t.Fatal("the same request did not get the stored receipt", receipt, e)
	}
	// A second pass selects nothing.
	maintainBlockedRetries(t, ctx, s, d)
	var activations, retries int
	var ended bool
	if e = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_activations),(SELECT count(*) FROM execution_retries),check_at='infinity' FROM agent_activations WHERE generation=1`).Scan(&activations, &retries, &ended); e != nil || activations != 2 || retries != 1 || !ended {
		t.Fatal("a second pass sent a retry", activations, retries, ended, e)
	}
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(w, &execution.Activities{Store: s})
	if e = w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	if e = d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	next := old
	next.Generation = 2
	next.Seal()
	if e = tc.GetWorkflow(ctx, next.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	var decisions int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions); e != nil || decisions != 1 {
		t.Fatal("decisions for one event", decisions, e)
	}
	if g, e = s.Agent(ctx, k, "a"); e != nil || g.Cursor != 1 || g.Status == "blocked" {
		t.Fatal(g.Cursor, g.Status, e)
	}
}

// outageStore is a database that fails each read of the next input with fault while down is above zero. Each read takes one
// from down.
type outageStore struct {
	*Store
	fault error
	down  atomic.Int32
}

func (s *outageStore) NextInput(ctx context.Context, a execution.Activation) (execution.Next, error) {
	if s.down.Add(-1) >= 0 {
		return execution.Next{}, s.fault
	}
	return s.Store.NextInput(ctx, a)
}

// outageRun is the agent "a" with one event, a worker on the store with the fault, and the started workflow of the agent.
func outageRun(t *testing.T, fault error, tries int32) (context.Context, client.Client, *outageStore, core.Scope, *execution.Dispatcher, execution.Activation) {
	t.Helper()
	s, _, ctx, tc := activationServices(t)
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{"x":1}`)})
	outage := &outageStore{Store: s, fault: fault}
	outage.down.Store(tries)
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(w, &execution.Activities{Store: outage})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(w.Stop)
	d := &execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "worker", Lease: 3 * time.Second}
	if e := d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	a.Seal()
	return ctx, tc, outage, k, d, a
}

// Intent: a short outage of the database does not stop an agent. Fault: six reads in a row fail, which takes 17 s or more.
// Witness: the real workflow, the agent and the rows of its retries. Verdict: the workflow completes the step with no block
// and no retry.
func TestAgentOutlastsAShortOutage(t *testing.T) {
	ctx, tc, s, k, _, a := outageRun(t, errors.New("database down"), 6)
	if e := tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal("the outage blocked the agent", e)
	}
	var decisions, retries int
	if e := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_decisions),(SELECT count(*) FROM execution_retries)`).Scan(&decisions, &retries); e != nil || decisions != 1 || retries != 0 {
		t.Fatal(decisions, retries, e)
	}
	if g, e := s.Agent(ctx, k, "a"); e != nil || g.Cursor != 1 || g.Status != "idle" {
		t.Fatal(g.Cursor, g.Status, e)
	}
}

// An agent that its workflow blocked as progression_failed gets one retry from the maintenance loop, and the run completes
// with no call from an operator. An outage does this after five minutes. The test uses an error that ends the step at once.
func TestBlockedAgentRecoversWithoutOperator(t *testing.T) {
	ctx, tc, s, k, d, a := outageRun(t, core.ErrConflict, 1)
	if e := tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e == nil {
		t.Fatal("the workflow completed with the fault")
	}
	g, e := s.Agent(ctx, k, "a")
	if e != nil || g.Status != "blocked" || g.Reason != "progression_failed" {
		t.Fatal("precondition: the fault blocks the agent", g.Status, g.Reason, e)
	}
	maintainBlockedRetries(t, ctx, s.Store, d)
	if g, e = s.Agent(ctx, k, "a"); e != nil || g.Status != "active" || g.ActiveGeneration != 2 {
		t.Fatalf("the agent stays blocked after the fault: status=%s reason=%s generation=%d error=%v", g.Status, g.Reason, g.ActiveGeneration, e)
	}
	if e = d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	a.Generation = 2
	a.Seal()
	if e = tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	var decisions, retries int
	if e = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_decisions),(SELECT count(*) FROM execution_retries WHERE operation='auto-retry-1')`).Scan(&decisions, &retries); e != nil || decisions != 1 || retries != 1 {
		t.Fatal("one decision and one automatic retry for one event", decisions, retries, e)
	}
	if g, e = s.Agent(ctx, k, "a"); e != nil || g.Cursor != 1 || g.Status == "blocked" {
		t.Fatal(g.Cursor, g.Status, e)
	}
}
