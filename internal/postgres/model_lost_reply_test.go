package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"sync"
	"testing"
	"time"
)

const lostEvent = `{"disposition":"reply_lost"}`

// modelCall is agent "a" with one pending model action. The reply goes to the recipient.
type modelCall struct {
	*testing.T
	s         *Store
	k         core.Scope
	a         execution.Activation
	p         program.Action
	wire      *routerHTTP
	recipient string
}

// openModelCall records the decision of agent "a" to call the model. Nothing is sent yet. The gateway gives the
// call the useful time of seconds. The ledger of the adapter is the store, or the result of fault for the store.
func openModelCall(t *testing.T, wire *routerHTTP, recipient string, seconds int, fault func(integration.Ledger) integration.Ledger) *modelCall {
	t.Helper()
	return openModelCalls(t, wire, recipient, 1, seconds, fault)
}

// openModelCalls is openModelCall with n calls in the decision. The first one is the call of the result.
func openModelCalls(t *testing.T, wire *routerHTTP, recipient string, n, seconds int, fault func(integration.Ledger) integration.Ledger) *modelCall {
	t.Helper()
	s, _ := database(t)
	ctx := context.Background()
	c := &modelCall{T: t, s: s, k: core.Scope{OrganizationID: "org", ExperimentID: "lost"}, wire: wire, recipient: recipient}
	if _, e := s.Create(ctx, c.k, core.Budget{Tokens: 100000, Micros: 1000000}); e != nil {
		t.Fatal(e)
	}
	c.a = registerProgress(t, s, c.k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	registerScript(t, s, c.k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", GatewayTargets: []string{"model"}, GatewayUses: 8})
	c.exec(`UPDATE agent_states SET action_policy=$1 WHERE agent='a'`, policy)
	c.configure(seconds, fault)
	if _, e := s.AppendEvent(ctx, c.k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	c.p = c.decideN(recipient, n)
	return c
}

func (c *modelCall) configure(seconds int, fault func(integration.Ledger) integration.Ledger) {
	c.Helper()
	var ledger integration.Ledger = c.s
	if fault != nil {
		ledger = fault(c.s)
	}
	c.exec(`DELETE FROM execution_gateway_targets`)
	routerAdapterWith(c.T, c.s, ledger, c.wire, routerConfig())
	g := c.s.gateways["model"]
	g.DeadlineSeconds = seconds
	c.exec(`DELETE FROM execution_gateway_targets`)
	if e := c.s.ConfigureGateways(context.Background(), []runtimewire.GatewayConfig{g}); e != nil {
		c.Fatal(e)
	}
}

// decide takes the next input of agent "a" and records the decision to call the model.
func (c *modelCall) decide(recipient string) program.Action {
	c.Helper()
	return c.decideN(recipient, 1)
}

func (c *modelCall) decideN(recipient string, calls int) program.Action {
	c.Helper()
	n, e := c.s.NextInput(context.Background(), c.a)
	if e != nil || n.Closed || n.Pending {
		c.Fatal(n, e)
	}
	var actions []program.Action
	for i := range calls {
		actions = append(actions, program.Action{ID: program.ActionID(n.Input.DecisionID, i), Kind: "gateway", Recipient: recipient, Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(`{"input":"hello"}`), Maximum: core.Budget{Tokens: 10000, Micros: 100000}}})
	}
	if _, e = c.s.RecordDecision(context.Background(), n.Input, program.Output{State: []byte(`{}`), Actions: actions}); e != nil {
		c.Fatal(e)
	}
	return actions[0]
}

func (c *modelCall) exec(sql string, args ...any) {
	c.Helper()
	if _, e := c.s.pool.Exec(context.Background(), sql, args...); e != nil {
		c.Fatal(e)
	}
}

func (c *modelCall) dispatch() runtimewire.Progress {
	c.Helper()
	p, e := c.s.DispatchActionProgress(context.Background(), c.a)
	if e != nil {
		c.Fatal(e)
	}
	return p
}

// await polls as the workflow does, each second and at the deadline, and gives the time at which the action ended. No poll before the end
// may give a state that blocks the agent.
func (c *modelCall) await(limit time.Duration) time.Time {
	c.Helper()
	for end := time.Now().Add(limit); time.Now().Before(end); {
		switch p := c.dispatch(); p.State {
		case runtimewire.Completed:
			return time.Now()
		case runtimewire.Running:
			time.Sleep(min(time.Second, time.Until(p.Deadline)))
		default:
			c.Fatalf("the state %s blocks the agent", p.State)
		}
	}
	c.Fatal("the call did not end")
	return time.Time{}
}

// open sends the request and leaves the call open. The worker has 1200 ms. It leaves an open call 500 ms before that.
func (c *modelCall) open() {
	c.Helper()
	ctx, stop := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer stop()
	_, _ = c.s.DispatchActionProgress(ctx, c.a)
	c.posts(1)
}

func (c *modelCall) deadline() time.Time {
	c.Helper()
	var raw []byte
	if e := c.s.pool.QueryRow(context.Background(), `SELECT request FROM gateway_attempts WHERE action=$1`, c.p.ID).Scan(&raw); e != nil {
		c.Fatal(e)
	}
	var q runtimewire.GatewayRequest
	if e := json.Unmarshal(raw, &q); e != nil || q.Deadline == nil {
		c.Fatal(q, e)
	}
	return *q.Deadline
}

// pastDeadline waits until the deadline is over for the clock of the worker and for the clock of the database.
func (c *modelCall) pastDeadline() {
	c.Helper()
	at := c.deadline().Add(50 * time.Millisecond)
	time.Sleep(time.Until(at))
	for past := false; !past; time.Sleep(10 * time.Millisecond) {
		if e := c.s.pool.QueryRow(context.Background(), `SELECT clock_timestamp()>$1`, at).Scan(&past); e != nil {
			c.Fatal(e)
		}
	}
}

// drain runs one maintenance pass after the deadline.
func (c *modelCall) drain() error {
	c.Helper()
	c.pastDeadline()
	return c.s.DrainModelAccounting(context.Background())
}

// ended checks the end of the action and the model events in the inbox of the recipient.
func (c *modelCall) ended(state, reason string, events ...string) {
	c.Helper()
	ctx := context.Background()
	var gotState, gotReason string
	if e := c.s.pool.QueryRow(ctx, `SELECT state,reason FROM proposed_actions WHERE action=$1`, c.p.ID).Scan(&gotState, &gotReason); e != nil {
		c.Fatal(e)
	}
	rows, e := c.s.pool.Query(ctx, `SELECT request FROM agent_inbox WHERE agent=$1 ORDER BY sequence`, c.recipient)
	if e != nil {
		c.Fatal(e)
	}
	defer rows.Close()
	got := []string{}
	for rows.Next() {
		var raw []byte
		if e = rows.Scan(&raw); e != nil {
			c.Fatal(e)
		}
		sub, e := decodeSubmission(raw)
		if e != nil {
			c.Fatal(e)
		}
		if sub.Kind == "gateway_result" {
			got = append(got, string(sub.Data))
		}
	}
	if rows.Err() != nil || gotState != state || gotReason != reason || fmt.Sprint(got) != fmt.Sprint(events) {
		c.Fatalf("the action ended as %s/%s with the events %q. Expected %s/%s with %q. %v", gotState, gotReason, got, state, reason, events, rows.Err())
	}
}

// money checks what the run paid and what it holds.
func (c *modelCall) money(used, held int64) {
	c.Helper()
	x, e := c.s.Get(context.Background(), c.k)
	if e != nil || x.Used.Micros != used || x.Reserved.Micros != held {
		c.Fatalf("used %d and held %d micro-USD. Expected %d and %d. %v", x.Used.Micros, x.Reserved.Micros, used, held, e)
	}
}

func (c *modelCall) posts(n int) {
	c.Helper()
	if got := strings.Count(c.wire.seen(), "POST"); got != n {
		c.Fatalf("%d paid requests. Expected %d: %s", got, n, c.wire.seen())
	}
}

// crashLedger loses the process at one write of the ledger.
type crashLedger struct {
	integration.Ledger
	at string
}

var errCrash = errors.New("injected process loss")

func (l crashLedger) BeginModel(ctx context.Context, q runtimewire.GatewayRequest, c integration.Admission) (integration.Operation, bool, error) {
	if l.at == "begin" {
		return integration.Operation{}, false, errCrash
	}
	return l.Ledger.BeginModel(ctx, q, c)
}
func (l crashLedger) DispatchModel(ctx context.Context, q runtimewire.GatewayRequest, c integration.Admission, input, output, micros int64) (bool, error) {
	if l.at == "dispatch" {
		return false, errCrash
	}
	return l.Ledger.DispatchModel(ctx, q, c, input, output, micros)
}
func (l crashLedger) RejectModel(ctx context.Context, q runtimewire.GatewayRequest, c integration.Admission, op integration.Operation) (integration.Operation, error) {
	if l.at == "conflict" { // Another worker wrote the ledger at the same time.
		return integration.Operation{}, core.ErrConflict
	}
	return l.Ledger.RejectModel(ctx, q, c, op)
}
func crashAt(write string) func(integration.Ledger) integration.Ledger {
	return func(l integration.Ledger) integration.Ledger { return crashLedger{l, write} }
}

// Intent: an agent hears about each model call that it makes, also when the reply is lost.
// Fault: the reply is lost at each point of one call.
// Witness: the inbox, the action, the budget of the run and the requests that left the process.
// Verdict: one event at the deadline and not before it, no second request, and the money of an unknown call stays held.
func TestLostModelReplyEndsAtTheDeadline(t *testing.T) {
	for _, c := range []struct {
		name            string
		wire            *routerHTTP
		fault           func(integration.Ledger) integration.Ledger
		event, reason   string
		posts           int
		used, held      int64 // after the maintenance pass
		accountingError error
	}{
		{"the stream stops after the ID", &routerHTTP{cut: true}, nil, lostEvent, "reply_lost", 1, 312, 0, nil},
		{"a refusal with an ID", &routerHTTP{fail: "502"}, nil, lostEvent, "reply_lost", 1, 312, 0, nil},
		{"a refusal without an ID", &routerHTTP{fail: "429", noID: true}, nil, lostEvent, "reply_lost", 1, 0, 100000, runtimewire.ErrUnknown},
		{"no reply", &routerHTTP{fail: "lost"}, nil, lostEvent, "reply_lost", 1, 0, 100000, runtimewire.ErrUnknown},
		{"a crash before the request", &routerHTTP{}, crashAt("dispatch"), lostEvent, "reply_lost", 0, 0, 0, nil},
		{"a crash before the first ledger write", &routerHTTP{}, crashAt("begin"), `{"disposition":"preflight_abandoned"}`, "", 0, 0, 0, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := openModelCall(t, c.wire, "a", 2, c.fault)
			if end := m.await(6 * time.Second); end.Before(m.deadline()) {
				t.Fatal("the call ended before its deadline")
			}
			m.ended("delivered", c.reason, c.event)
			m.posts(c.posts)
			if e := m.drain(); !errors.Is(e, c.accountingError) && !(c.event != lostEvent && errors.Is(e, core.ErrNotFound)) {
				t.Fatal(e)
			}
			m.money(c.used, c.held)
			m.ended("delivered", c.reason, c.event)
			m.posts(c.posts)
			// The agent reads the event as its next input, so its own code can ask again.
			m.p = m.decide("a")
		})
	}
}

// Intent: a call that is only slow does not end the agent.
// Fault: the provider sends no header, so the call has no generation ID.
// Witness: the state of each poll. The workflow blocks an agent after eight unknown states.
// Verdict: the call is running until its deadline.
func TestSlowModelCallIsNotUnknown(t *testing.T) {
	for name, wire := range map[string]*routerHTTP{"no ID": {fail: "lost"}, "an ID": {cut: true}} {
		t.Run(name, func(t *testing.T) {
			m := openModelCall(t, wire, "a", 60, nil)
			for i := 0; i < 9; i++ {
				if p := m.dispatch(); p.State != runtimewire.Running || !p.Deadline.Equal(m.deadline()) {
					t.Fatal(i, p)
				}
			}
		})
	}
}

// Intent: a paid reply that is in the ledger reaches the agent, also when the last poll comes late.
// Fault: the reply is complete just before the deadline, or no worker polls before the deadline.
// Witness: the inbox and the budget. Verdict: the agent gets the text, and the cost is settled.
func TestLateCompleteModelReplyReachesTheAgent(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("no poll before the deadline %v", late), func(t *testing.T) {
			wire := &routerHTTP{hold: make(chan struct{}), closed: make(chan struct{})}
			m := openModelCall(t, wire, "a", 3, nil)
			if late {
				m.open()
				close(wire.hold)
				<-wire.closed
				m.pastDeadline()
			} else {
				// The first poll ends 500 ms before the deadline, and the reply is complete after it.
				release := time.AfterFunc(2700*time.Millisecond, func() { close(wire.hold) })
				defer release.Stop()
			}
			m.await(6 * time.Second)
			m.ended("delivered", "", `{"disposition":"completed","text":"answer"}`)
			m.money(467, 0)
			m.posts(1)
		})
	}
}

// Intent: the worker and Temporal have different clocks. A workflow that sees the deadline as over blocks the agent.
// Fault: a poll 1.5 s before the deadline of a lost call. Verdict: no answer "running" leaves the worker so late.
func TestModelPollNearTheDeadlineWaitsForIt(t *testing.T) {
	m := openModelCall(t, &routerHTTP{fail: "lost"}, "a", 3, nil)
	m.dispatch()
	time.Sleep(time.Until(m.deadline()) - 1500*time.Millisecond)
	if p := m.dispatch(); p.State != runtimewire.Completed || time.Now().Before(m.deadline()) {
		t.Fatal(p, time.Until(m.deadline()))
	}
	m.ended("delivered", "reply_lost", lostEvent)
}

// Intent: the maintenance pass and the worker can both end a call. The agent gets one event.
// Fault: the pass comes first, second, or at the same time.
// Witness: the inbox and the budget. Verdict: one event and one settlement in each order.
func TestMaintenanceAndWorkerDeliverOneModelEvent(t *testing.T) {
	complete := `{"disposition":"completed","text":"answer"}`
	for _, order := range []string{"maintenance first", "worker first", "together"} {
		for _, reply := range []string{lostEvent, complete} {
			t.Run(order+" "+reply[16:22], func(t *testing.T) {
				wire := &routerHTTP{cut: reply == lostEvent, hold: make(chan struct{}), closed: make(chan struct{})}
				used, reason := int64(312), "reply_lost"
				if reply == complete {
					used, reason = 467, ""
				}
				m := openModelCall(t, wire, "a", 2, nil)
				m.open()
				close(wire.hold)
				<-wire.closed
				m.pastDeadline()
				switch order {
				case "maintenance first":
					if e := m.drain(); e != nil {
						t.Fatal(e)
					}
					m.ended("delivered", reason, reply)
					m.dispatch()
				case "worker first":
					m.dispatch()
					m.ended("delivered", reason, reply)
					if e := m.drain(); e != nil && !errors.Is(e, core.ErrNotFound) {
						t.Fatal(e)
					}
				case "together":
					var wg sync.WaitGroup
					for i := 0; i < 4; i++ {
						wg.Add(2)
						go func() {
							defer wg.Done()
							if _, e := m.s.DispatchActionProgress(context.Background(), m.a); e != nil && !errors.Is(e, errReplyLost) {
								t.Error("worker:", e)
							}
						}()
						go func() {
							defer wg.Done()
							// A pass that waits too long for the run row stops. The pass below ends its work.
							if e := m.drain(); e != nil && !errors.Is(e, core.ErrNotFound) && !errors.Is(e, context.DeadlineExceeded) {
								t.Error("maintenance:", e)
							}
						}()
					}
					wg.Wait()
					m.exec(`UPDATE model_reconcile_schedule SET next_at=now()`)
					if e := m.drain(); e != nil && !errors.Is(e, core.ErrNotFound) {
						t.Fatal(e)
					}
				}
				m.ended("delivered", reason, reply)
				m.money(used, 0)
				m.posts(1)
				var open int
				if e := m.s.pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM model_reconcile_schedule)+(SELECT count(*) FROM gateway_attempts WHERE result IS NULL)`).Scan(&open); e != nil || open != 0 {
					t.Fatal("open records after the settlement", open, e)
				}
			})
		}
	}
}

// Intent: only a run and an agent that may still act get the event. The money is settled in each case.
// Fault: the state changes while the call is open. Witness: the action, the inbox and the budget.
// Verdict: the table. The path of the worker and the path of the maintenance pass agree.
func TestModelEventNeedsARunAndARecipient(t *testing.T) {
	cancel := func(m *modelCall) {
		if _, e := m.s.Accept(context.Background(), m.k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandCancel, ExpectedRevision: 1, Payload: []byte(`{}`)}); e != nil {
			m.Fatal(e)
		}
	}
	for _, c := range []struct {
		name          string
		change        func(*modelCall)
		state, reason string
	}{
		{"missing recipient", func(m *modelCall) {}, "failed", "recipient_missing"},
		{"cancelled run", cancel, "fenced", "gateway_result_quarantined"},
		{"revoked gateway", func(m *modelCall) {
			m.exec(`UPDATE agent_states SET action_policy='{"role":"worker","disabled":false,"recipients":null}' WHERE agent='a'`)
		}, "fenced", "gateway_result_quarantined"},
		{"finished recipient", func(m *modelCall) { m.exec(`UPDATE agent_states SET status='finished' WHERE agent='b'`) }, "failed", "recipient_terminal"},
		{"full inbox", func(m *modelCall) { m.exec(`UPDATE agent_states SET next_sequence=100 WHERE agent='b'`) }, "failed", "recipient_capacity_exhausted"},
	} {
		for _, path := range []string{"worker", "maintenance"} {
			t.Run(c.name+" "+path, func(t *testing.T) {
				recipient := "b"
				if c.name == "missing recipient" {
					recipient = "nobody"
				}
				m := openModelCall(t, &routerHTTP{cut: true}, recipient, 2, nil)
				m.open()
				c.change(m)
				m.pastDeadline()
				if path == "worker" {
					m.dispatch()
					m.ended(c.state, c.reason)
				}
				if e := m.drain(); e != nil {
					t.Fatal(e)
				}
				m.ended(c.state, c.reason)
				m.money(312, 0)
			})
		}
	}
}

// Intent: a pause stops new work. It does not lose the reply of a call that is already paid.
// Fault: the run is paused while the call is open. Witness: the inbox during the pause and the next input after it.
// Verdict: the reply waits in the inbox, and the agent reads it after the resume.
func TestPauseKeepsTheReplyOfAnOpenModelCall(t *testing.T) {
	for name, wire := range map[string]*routerHTTP{`{"disposition":"completed","text":"answer"}`: {}, lostEvent: {cut: true}} {
		t.Run(name[16:22], func(t *testing.T) {
			wire.hold = make(chan struct{})
			m := openModelCall(t, wire, "a", 2, nil)
			m.open()
			if _, e := m.s.Accept(context.Background(), m.k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
				t.Fatal(e)
			}
			close(wire.hold)
			m.await(6 * time.Second)
			reason := ""
			if name == lostEvent {
				reason = "reply_lost"
			}
			m.ended("delivered", reason, name)
			if n, e := m.s.NextInput(context.Background(), m.a); e != nil || !n.Closed {
				t.Fatal("a paused run started a step", n, e)
			}
			if _, e := m.s.Accept(context.Background(), m.k, policyCommand("resume", 2, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)); e != nil {
				t.Fatal(e)
			}
			m.reclaim()
			n, e := m.s.NextInput(context.Background(), m.a)
			if e != nil || n.Input.Event.Kind != "gateway_result" || string(n.Input.Event.Data) != name {
				t.Fatal(n, e)
			}
		})
	}
}

// reclaim takes the wakeup of the active generation of agent "a", as the dispatcher does after a resume or a retry.
func (c *modelCall) reclaim() {
	c.Helper()
	ctx := context.Background()
	g, e := c.s.Agent(ctx, c.k, "a")
	if e != nil {
		c.Fatal(e)
	}
	for {
		claim, e := c.s.ClaimActivation(ctx, c.s.cell, c.s.generation, "test", time.Minute)
		if e != nil {
			c.Fatal("no wakeup for the active generation", g.ActiveGeneration, e)
		}
		if e = c.s.AckActivation(ctx, claim); e != nil {
			c.Fatal(e)
		}
		if claim.Activation.AgentID == "a" && claim.Activation.Generation == g.ActiveGeneration {
			c.a = claim.Activation
			return
		}
	}
}

// Intent: a pause between a decision and its model call delays the call. It does not end the agent.
// Fault: the pause comes before the request. Witness: the requests, the agent and the inbox.
// Verdict: no request during the pause, one request after the resume, and the agent is never blocked.
func TestPauseBeforeAModelCallDelaysIt(t *testing.T) {
	m := openModelCall(t, &routerHTTP{}, "a", 5, nil)
	ctx := context.Background()
	if _, e := m.s.Accept(ctx, m.k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
		t.Fatal(e)
	}
	m.dispatch()
	if n, e := m.s.NextInput(ctx, m.a); e != nil || !n.Closed {
		t.Fatal(n, e)
	}
	m.posts(0)
	if g, e := m.s.Agent(ctx, m.k, "a"); e != nil || g.Status != "held" {
		t.Fatal(g.Status, g.Reason, e)
	}
	if _, e := m.s.ClaimActivation(ctx, m.s.cell, m.s.generation, "test", time.Minute); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("a paused run gave a wakeup", e)
	}
	if _, e := m.s.Accept(ctx, m.k, policyCommand("resume", 2, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)); e != nil {
		t.Fatal(e)
	}
	m.reclaim()
	m.await(6 * time.Second)
	m.posts(1)
}

// Intent: a cancelled run with a blocked agent can close after its last call is settled.
// Fault: the workflow blocks the agent, or the agent finished, while the call is open. Then the run is cancelled.
// Witness: the action, the inbox, the budget and the command close_for_retention.
// Verdict: the action stays open until the cost is settled. Then it ends, no event comes, and the close succeeds.
func TestCancelledRunWithABlockedAgentCloses(t *testing.T) {
	for _, status := range []string{"active", "finished"} {
		t.Run(status, func(t *testing.T) {
			m := completeOpen(t, "a")
			m.exec(`UPDATE agent_states SET status=$1 WHERE agent='a'`, status)
			m.block(m.a)
			fenceRetention(t, m.s, m.k)
			m.ended("pending", "")
			m.close(core.ErrDenied)
			m.pastDeadline()
			if e := m.drain(); e != nil {
				t.Fatal(e)
			}
			m.ended("fenced", "gateway_result_quarantined")
			m.money(467, 0)
			m.close(nil)
		})
	}
}

// Intent: a cancel that comes between a decision and its model call ends the action, so the run can close.
// Fault: the run is cancelled before the request. Witness: the requests, the action and the reason of the block.
// Verdict: no request leaves, and the action and the activation end as cancelled.
func TestCancelBeforeAModelCallEndsTheAction(t *testing.T) {
	m := openModelCall(t, &routerHTTP{}, "a", 5, nil)
	fenceRetention(t, m.s, m.k)
	m.dispatch()
	m.posts(0)
	m.ended("fenced", "cancelled")
	if g, e := m.s.Agent(context.Background(), m.k, "a"); e != nil || g.Status != "blocked" || g.Reason != "cancelled" {
		t.Fatal(g.Status, g.Reason, e)
	}
}

// Intent: a paid reply that is larger than the event limit of the run does not stop the agent.
// Fault: the event limit of the run is lower than the size of the reply. Witness: the inbox and the budget.
// Verdict: the agent gets a small event with the size and the digest, and the complete reply stays in the ledger.
func TestModelReplyAboveTheEventLimitOfTheRun(t *testing.T) {
	text := strings.Repeat("x", 600)
	m := openModelCall(t, &routerHTTP{stream: routerStream(text, "stop", routerUsage)}, "a", 5, nil)
	m.exec(`UPDATE experiments SET execution_limits=convert_to(replace(convert_from(execution_limits,'UTF8'),'"max_event_bytes":16384','"max_event_bytes":512'),'UTF8')`)
	m.await(6 * time.Second)
	response := `{"disposition":"completed","text":"` + text + `"}`
	m.ended("delivered", "observation_too_large", fmt.Sprintf(`{"version":2,"status":"observation_too_large","response_digest":"%s","response_bytes":%d}`, program.Digest([]byte(response)), len(response)))
	m.money(467, 0)
}
