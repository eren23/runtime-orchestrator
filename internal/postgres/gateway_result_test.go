package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

const completeEvent = `{"disposition":"completed","text":"answer"}`

// request reads the persisted request of the call.
func (c *modelCall) request() runtimewire.GatewayRequest {
	c.Helper()
	var raw []byte
	var q runtimewire.GatewayRequest
	if e := c.s.pool.QueryRow(context.Background(), `SELECT request FROM gateway_attempts WHERE action=$1`, c.p.ID).Scan(&raw); e != nil {
		c.Fatal(e)
	}
	if e := json.Unmarshal(raw, &q); e != nil || q.Deadline == nil {
		c.Fatal(q, e)
	}
	return q
}

// completeOpen opens a call and lets its reply become complete in the ledger. No worker sees the reply.
func completeOpen(t *testing.T, recipient string) *modelCall {
	t.Helper()
	wire := &routerHTTP{hold: make(chan struct{}), closed: make(chan struct{})}
	m := openModelCall(t, wire, recipient, 2, nil)
	m.open()
	close(wire.hold)
	<-wire.closed
	return m
}

func (c *modelCall) status(agent, status, reason string) {
	c.Helper()
	if g, e := c.s.Agent(context.Background(), c.k, agent); e != nil || g.Status != status || g.Reason != reason {
		c.Fatalf("agent %s is %s/%s. Expected %s/%s. %v", agent, g.Status, g.Reason, status, reason, e)
	}
}

func (c *modelCall) block(a execution.Activation) {
	c.Helper()
	if e := c.s.BlockActivation(context.Background(), a, "progression_failed"); e != nil {
		c.Fatal(e)
	}
}

// close takes the open wakeups, as the dispatcher and the workflows do, and then closes the run for retention.
func (c *modelCall) close(want error) {
	c.Helper()
	ctx := context.Background()
	for {
		claim, e := c.s.ClaimActivation(ctx, c.s.cell, c.s.generation, "test", time.Minute)
		if errors.Is(e, core.ErrNotFound) {
			break
		}
		if e != nil {
			c.Fatal(e)
		}
		if e = c.s.AckActivation(ctx, claim); e != nil {
			c.Fatal(e)
		}
		if n, e := c.s.NextInput(ctx, claim.Activation); e != nil || !n.Closed {
			c.Fatal(n, e)
		}
	}
	if _, e := c.s.Accept(context.Background(), c.k, retentionCommand("close_for_retention", 2)); !errors.Is(e, want) {
		c.Fatalf("the close gave %v. Expected %v", e, want)
	}
}

// Intent: an outage that blocks an agent for a moment does not lose the paid reply that the agent waits for.
// Fault: the recipient is blocked when the reply comes. The recipient is the sender or another agent.
// Witness: the inbox and the status before the retry, then the next input after the automatic retry.
// Verdict: the event waits in the inbox, the agent stays blocked until its retry, and then it reads the event. The path of
// the worker and the path of the maintenance pass agree.
func TestBlockedRecipientGetsTheReplyAfterItsRetry(t *testing.T) {
	for _, recipient := range []string{"a", "b"} {
		for _, path := range []string{"worker", "maintenance"} {
			t.Run(recipient+" "+path, func(t *testing.T) {
				ctx := context.Background()
				m := completeOpen(t, recipient)
				blocked := m.a
				if recipient == "b" {
					if _, e := m.s.AppendEvent(ctx, m.k, "b", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
						t.Fatal(e)
					}
					blocked = activationFor(m.k, "b", 1)
				}
				m.block(blocked)
				m.pastDeadline()
				if path == "worker" {
					m.dispatch()
				} else if e := m.drain(); e != nil {
					t.Fatal(e)
				}
				m.ended("delivered", "", completeEvent)
				m.status(recipient, "blocked", "progression_failed")
				blockedRetryDue(t, m.s)
				if e := drainBlockedRetries(ctx, m.s); e != nil {
					t.Fatal(e)
				}
				m.status(recipient, "active", "")
				if recipient == "a" {
					m.reclaim()
					m.decide("a")
				} else {
					for _, kind := range []string{"start", "gateway_result"} {
						n, e := m.s.NextInput(ctx, activationFor(m.k, "b", 2))
						if e != nil || n.Input.Event.Kind != kind {
							t.Fatal(n, e)
						}
						if _, e = m.s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`)}); e != nil {
							t.Fatal(e)
						}
					}
				}
				m.money(467, 0)
				m.posts(1)
			})
		}
	}
}

// Intent: only the result of a gateway call waits for a blocked agent. Fault: another agent sends a message to it.
// Witness: the action and the inbox. Verdict: the message ends as failed, as before, and the sender goes on.
func TestMessageToABlockedAgentFails(t *testing.T) {
	ctx := context.Background()
	s, _ := database(t)
	k := core.Scope{OrganizationID: "org", ExperimentID: "message"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "b", FromEvent: true}}})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	for _, agent := range []string{"a", "b"} {
		if _, e := s.AppendEvent(ctx, k, agent, execution.Submission{Version: 1, EventID: "start-" + agent, Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
			t.Fatal(e)
		}
	}
	if e := s.BlockActivation(ctx, activationFor(k, "b", 1), "progression_failed"); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	p := program.Action{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "message", Recipient: "b", Message: []byte(`{}`)}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{p}}); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	var state, reason string
	var events int
	if e = s.pool.QueryRow(ctx, `SELECT state,reason,(SELECT count(*) FROM agent_inbox WHERE agent='b') FROM proposed_actions`).Scan(&state, &reason, &events); e != nil || state != "failed" || reason != "recipient_terminal" || events != 1 {
		t.Fatal(state, reason, events, e)
	}
	if n, e = s.NextInput(ctx, a); e != nil || !n.Closed {
		t.Fatal("the sender did not go on", n, e)
	}
}

// Intent: a worker with no free place still ends a call at its deadline, and it sends no new request.
// Fault: other calls of the same organization use each place of the worker. A decision has two calls, and the first one is lost.
// Witness: the answers of the activity, the inbox and the requests. The workflow blocks an agent when the deadline of a
// wait is over, so an answer that comes just before the deadline must not be a wait.
// Verdict: the agent waits for a place before the deadline. At the deadline, the first call ends without a place. The
// second call waits for a place.
func TestFullWorkerStillEndsAModelCall(t *testing.T) {
	ctx := context.Background()
	m := openModelCalls(t, &routerHTTP{cut: true}, "a", 2, 4, nil)
	m.open()
	gate := capacity.NewGate(1, 1)
	free, ok := gate.Try("org")
	if !ok {
		t.Fatal("no place")
	}
	acts := execution.Activities{Store: m.s, Gate: gate}
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy == nil || !r.Busy.Deadline.Equal(m.deadline()) {
		t.Fatal("before the deadline", r, e)
	}
	time.Sleep(time.Until(m.deadline()) - time.Second)
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy != nil || r.Progress.State != runtimewire.Running || !r.Progress.Deadline.After(m.deadline().Add(time.Minute)) {
		t.Fatal("at the deadline", r, e)
	}
	m.ended("delivered", "reply_lost", lostEvent)
	m.posts(1)
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy == nil {
		t.Fatal("the second call did not wait", r, e)
	}
	m.posts(1)
	free()
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy != nil {
		t.Fatal("with a free place", r, e)
	}
	m.posts(2)
}

// Intent: a lower time limit of the run does not stop a step that has its time already. Fault: the limit goes below the age of
// the run during the first of two calls, and no place is free at the deadline of the call and after it. Witness: the answers
// for the workflow. Verdict: the second call has the time of its step in each answer, so the workflow does not block the agent.
func TestFullWorkerGivesTheNextCallTheTimeOfItsStep(t *testing.T) {
	ctx := context.Background()
	m := openModelCalls(t, &routerHTTP{cut: true}, "a", 2, 3, nil)
	m.open()
	m.exec(`UPDATE experiments SET execution_created_at=execution_created_at-interval '1 day'`)
	var step time.Time
	if e := m.s.pool.QueryRow(ctx, `SELECT deadline FROM agent_step_grants WHERE agent='a'`).Scan(&step); e != nil || !step.After(m.deadline().Add(time.Minute)) {
		t.Fatal(step, e)
	}
	acts := execution.Activities{Store: m.s, Gate: capacity.NewGate(1, 1)}
	free, _ := acts.Gate.Try("org")
	defer free()
	time.Sleep(time.Until(m.deadline()) - time.Second)
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy != nil || r.Progress.State != runtimewire.Running || !r.Progress.Deadline.Equal(step) {
		t.Fatal(r, e)
	}
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy == nil || !r.Busy.Deadline.Equal(step) {
		t.Fatal("the next wait for a place", r.Busy, e)
	}
	m.posts(1)
}

// Intent: an agent whose step has no time left stops with the correct reason. Fault: the step ends with the first of two calls,
// or after its only call, and no place is free. Witness: the answer of the activity, the agent and the requests.
// Verdict: the second call is not sent and does not stay pending. With no second call, the dispatch is complete.
func TestFullWorkerAtTheEndOfAStep(t *testing.T) {
	ctx := context.Background()
	for calls, end := range map[int][2]string{1: {"active", ""}, 2: {"blocked", "duration_exhausted"}} {
		t.Run(fmt.Sprint(calls), func(t *testing.T) {
			m := openModelCalls(t, &routerHTTP{cut: true}, "a", calls, 3, nil)
			m.open()
			m.exec(`UPDATE agent_step_grants SET deadline=$1`, m.deadline().Add(-500*time.Millisecond)) // The two clocks agree on this end.
			acts := execution.Activities{Store: m.s, Gate: capacity.NewGate(1, 1)}
			free, _ := acts.Gate.Try("org")
			defer free()
			time.Sleep(time.Until(m.deadline()) - time.Second)
			if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy != nil || r.Progress.State != runtimewire.Completed {
				t.Fatal(r, e)
			}
			m.ended("delivered", "reply_lost", lostEvent)
			m.status("a", end[0], end[1])
			m.posts(1)
			var pending int
			if e := m.s.pool.QueryRow(ctx, `SELECT count(*) FROM proposed_actions WHERE state='pending'`).Scan(&pending); e != nil || pending != 0 {
				t.Fatal("pending actions", pending, e)
			}
		})
	}
}

// Intent: a full worker does not change the rules of a tool call. Fault: no free place near the deadline of the call.
// Witness: the answers of the activity, the action and the budget.
// Verdict: before the deadline, the answer is a wait for a place, so the workflow can still look for the result. After the
// deadline, the call fails as it does with a free place. The action stays open and the reservation stays held.
func TestFullWorkerKeepsTheRulesOfATool(t *testing.T) {
	ctx := context.Background()
	m, _ := toolCall(t, 2)
	acts := execution.Activities{Store: m.s, Gate: capacity.NewGate(1, 1)}
	free, _ := acts.Gate.Try("org")
	defer free()
	time.Sleep(time.Until(m.deadline()) - 1500*time.Millisecond)
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy == nil || !time.Now().Before(m.deadline()) {
		t.Fatal("before the deadline", r, e)
	}
	m.pastDeadline()
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy != nil || r.Progress.State != runtimewire.Failed {
		t.Fatal("after the deadline", r, e)
	}
	m.ended("pending", "")
	m.money(0, 5)
}

// Intent: a full worker does not block an agent whose call the maintenance pass ended.
// Fault: no free place, and the maintenance pass gives the reply first. The pass comes before the poll of the worker, or
// while the worker waits for the deadline. The decision has one call or two calls.
// Witness: the answer of the activity and the requests. Verdict: with no action left, the dispatch is complete without a
// place. A second call is not sent without a place.
func TestFullWorkerAfterTheMaintenancePass(t *testing.T) {
	ctx := context.Background()
	for _, calls := range []int{1, 2} {
		t.Run(fmt.Sprint(calls), func(t *testing.T) {
			wire := &routerHTTP{hold: make(chan struct{}), closed: make(chan struct{})}
			m := openModelCalls(t, wire, "b", calls, 3, nil)
			m.open()
			close(wire.hold)
			<-wire.closed
			acts := execution.Activities{Store: m.s, Gate: capacity.NewGate(1, 1)}
			free, _ := acts.Gate.Try("org")
			defer free()
			pass := func() {
				m.exec(`UPDATE model_reconcile_schedule SET next_at=now()`)
				if e := m.s.DrainModelAccounting(ctx); e != nil {
					t.Error(e)
				}
			}
			want := runtimewire.Completed
			if calls == 1 {
				pass()
			} else {
				want = runtimewire.Running
				time.Sleep(time.Until(m.deadline()) - 1500*time.Millisecond)
				var wg sync.WaitGroup
				defer wg.Wait()
				wg.Go(func() {
					time.Sleep(500 * time.Millisecond)
					pass()
				})
			}
			if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy != nil || r.Progress.State != want {
				t.Fatal(r, e)
			}
			m.ended("delivered", "", completeEvent)
			m.posts(1)
		})
	}
}

// Intent: a full worker ends or holds an agent whose call is refused, and does not fail.
// Fault: a crash left a reserved call, the run is cancelled or paused, and no place is free at the deadline.
// Witness: the answer of the activity, the agent and the requests. Verdict: the same end as with a free place.
func TestFullWorkerWithARefusedCall(t *testing.T) {
	ctx := context.Background()
	for _, status := range []string{"blocked/cancelled", "held/paused"} {
		t.Run(status, func(t *testing.T) {
			m := openModelCall(t, &routerHTTP{}, "a", 2, nil)
			if _, _, state, e := m.s.reserveGateway(ctx, m.a, m.p); e != nil || state != "reserved" {
				t.Fatal(state, e)
			}
			if status == "blocked/cancelled" {
				fenceRetention(t, m.s, m.k)
			} else if _, e := m.s.Accept(ctx, m.k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
				t.Fatal(e)
			}
			m.pastDeadline()
			acts := execution.Activities{Store: m.s, Gate: capacity.NewGate(1, 1)}
			free, _ := acts.Gate.Try("org")
			defer free()
			if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy != nil {
				t.Fatal(r, e)
			}
			if g, e := m.s.Agent(ctx, m.k, "a"); e != nil || g.Status+"/"+g.Reason != status {
				t.Fatal(g.Status, g.Reason, e)
			}
			m.posts(0)
		})
	}
}

// Intent: a cancelled run can close, also when a crash left a call that was never sent.
// Fault: the worker stops at each point before the request. The agent is blocked before the cancel, after it, or not at all.
// An agent that finished in the same decision stays finished when its workflow stops.
// Witness: the requests, the budget, the action and the command close_for_retention.
// Verdict: nothing is sent or paid, no action stays pending, and the close succeeds.
func TestCancelledRunWithAnUnsentCallCloses(t *testing.T) {
	ctx := context.Background()
	for _, sent := range []string{"no reservation", "reserved", "no ledger row"} {
		for _, end := range []string{"blocked before the cancel", "finished and blocked before the cancel", "blocked after the cancel", "live worker"} {
			t.Run(sent+" "+end, func(t *testing.T) {
				m := openModelCall(t, &routerHTTP{}, "a", 3, crashAt("begin"))
				switch sent {
				case "reserved":
					if _, _, state, e := m.s.reserveGateway(ctx, m.a, m.p); e != nil || state != "reserved" {
						t.Fatal(state, e)
					}
				case "no ledger row":
					m.dispatch()
				}
				if end == "finished and blocked before the cancel" {
					m.exec(`UPDATE agent_states SET status='finished' WHERE agent='a'`)
				}
				if strings.HasSuffix(end, "blocked before the cancel") {
					m.block(m.a)
				}
				fenceRetention(t, m.s, m.k)
				if end == "blocked after the cancel" {
					m.block(m.a)
				}
				if end == "live worker" {
					if sent == "no ledger row" {
						m.pastDeadline()
					}
					m.dispatch()
					if n, e := m.s.NextInput(ctx, m.a); e != nil || !n.Closed {
						t.Fatal(n, e)
					}
					if e := m.s.DrainModelAccounting(ctx); e != nil && !errors.Is(e, core.ErrNotFound) {
						t.Fatal(e)
					}
				}
				m.close(nil)
				var state, reason string
				if e := m.s.pool.QueryRow(ctx, `SELECT state,reason FROM proposed_actions`).Scan(&state, &reason); e != nil || state != "fenced" {
					t.Fatal(state, reason, e)
				}
				m.money(0, 0)
				m.posts(0)
			})
		}
	}
}

// Intent: a cancel never settles a call that can be paid.
// Fault: the reply of a sent call is lost and the agent is blocked. The gateway is a model with no ID, or a tool.
// Witness: the budget and the command close_for_retention. Verdict: the reservation stays held, and the close is refused.
func TestCancelledRunWithASentCallKeepsItsReservation(t *testing.T) {
	t.Run("model", func(t *testing.T) {
		m := openModelCall(t, &routerHTTP{fail: "lost"}, "a", 2, nil)
		m.open()
		fenceRetention(t, m.s, m.k)
		m.block(m.a)
		m.pastDeadline()
		if e := m.drain(); !errors.Is(e, runtimewire.ErrUnknown) {
			t.Fatal(e)
		}
		m.close(core.ErrDenied)
		m.money(0, 100000)
	})
	t.Run("paid model with no lookup left", func(t *testing.T) {
		m := completeOpen(t, "a")
		m.block(m.a)
		fenceRetention(t, m.s, m.k)
		m.exec(`DELETE FROM model_reconcile_schedule`) // The ledger row is then the only sign that the request was sent.
		m.close(core.ErrDenied)
		m.money(0, 100000)
	})
	t.Run("tool", func(t *testing.T) {
		m, _ := toolCall(t, 0)
		fenceRetention(t, m.s, m.k)
		m.block(m.a)
		m.close(core.ErrDenied)
		m.money(0, 5)
	})
}

// Intent: a restored database never says that a call was free.
// Fault: the original process sent a request, and the backup does not have the write from just before it. The backup has the
// dispatched action with no ledger row, or a ledger row in the state counting. An operator permits only lookups. After a
// hold and a clear, a call with no ledger row stays held too, because the hold can have come from lost writes.
// Witness: the ledger, the budget, the inbox and the command close_for_retention.
// Verdict: no event, no settlement and no close. The reservation stays held.
func TestRestoredRunKeepsACallWithALostLedgerRow(t *testing.T) {
	ctx := context.Background()
	for _, recovered := range []string{"held", "restored", "cleared"} {
		for _, c := range []struct {
			name, crash, state, capability string
		}{{"no row", "begin", "dispatched", "gateway_lookup_only"}, {"counting", "dispatch", "counting", "model_lookup_only"}} {
			if recovered == "cleared" && c.state == "counting" {
				continue
			}
			t.Run(c.name+" "+recovered, func(t *testing.T) {
				m := openModelCall(t, &routerHTTP{}, "a", 3, crashAt(c.crash))
				m.dispatch()
				raw, _ := json.Marshal(m.request())
				m.pastDeadline()
				proof := recoveryProof("lookup", "recovery_transport", m.k, "gateway-"+m.p.ID, c.state, program.Digest(raw))
				proof.Agent, proof.Coverage = "a", append(proof.Coverage, c.capability)
				activation := fixtureActivation()
				if recovered == "restored" {
					activation = recovery.Activation{Deployment: "restore-deployment", Epoch: 2, Namespace: "restore-0123456789abcdef"}
					proof.Deployment, proof.Epoch, proof.Generation = activation.Deployment, 2, 2
				}
				activation.Evidence = []recovery.Evidence{proof}
				switch recovered {
				case "restored":
					if e := m.s.InstallRecovery(ctx, recovery.Install{Activation: activation, ExpectedEpoch: 1, Mode: "restore", Actor: "operator", Reason: "test"}); e != nil {
						t.Fatal(e)
					}
				case "held":
					m.exec(`UPDATE recovery_authority SET held=true`)
				case "cleared":
					m.exec(`UPDATE recovery_authority SET generation=generation+2`)
				}
				if e := m.s.ConfigureRecovery(ctx, activation); e != nil {
					t.Fatal(e)
				}
				if c.state == "counting" {
					if e := m.drain(); !errors.Is(e, core.ErrDenied) {
						t.Fatal(e)
					}
				} else if _, e := m.s.DispatchActionProgress(ctx, m.a); !errors.Is(e, core.ErrDenied) {
					t.Fatal(e)
				}
				m.block(m.a)
				fenceRetention(t, m.s, m.k)
				if recovered == "cleared" {
					m.close(core.ErrDenied) // Only the lost authority of the call refuses this close.
				} else if _, e := m.s.Accept(ctx, m.k, retentionCommand("close_for_retention", 2)); !errors.Is(e, core.ErrDenied) {
					t.Fatal(e)
				}
				m.ended("pending", "")
				m.money(0, 100000)
			})
		}
	}
}

// Intent: the event of a call and its ledger row never disagree.
// Fault: the ledger changes between the last read of the worker and the delivery, or after the delivery.
// Witness: the inbox and the budget. Verdict: reply_lost needs a ledger row with no end. A reply that comes just before the
// delivery reaches the agent. A reply that comes after it settles the real cost and gives no second event.
func TestReplyThatRacesTheEndOfItsCall(t *testing.T) {
	ctx := context.Background()
	t.Run("just before the delivery", func(t *testing.T) {
		m := completeOpen(t, "a")
		m.pastDeadline()
		if e := m.s.deliverLostReply(ctx, m.request(), m.s.gateways["model"].ConfigurationDigest); !errors.Is(e, errReplyLost) {
			t.Fatal(e)
		}
		m.ended("pending", "")
		m.dispatch()
		m.ended("delivered", "", completeEvent)
	})
	t.Run("no ledger row", func(t *testing.T) {
		m := openModelCall(t, &routerHTTP{}, "a", 3, crashAt("begin"))
		m.dispatch()
		if e := m.s.deliverLostReply(ctx, m.request(), m.s.gateways["model"].ConfigurationDigest); !errors.Is(e, errReplyLost) {
			t.Fatal(e)
		}
		m.ended("pending", "")
	})
	t.Run("at the same time as the first ledger write", func(t *testing.T) {
		m := openModelCall(t, &routerHTTP{}, "a", 3, crashAt("begin"))
		m.dispatch()
		m.configure(3, crashAt("conflict"))
		m.pastDeadline()
		// The activity tries this error again. A conflict ends the activity and blocks the agent.
		if _, e := m.s.DispatchActionProgress(ctx, m.a); !errors.Is(e, errReplyLost) {
			t.Fatal(e)
		}
		m.ended("pending", "")
		m.configure(3, nil)
		m.dispatch()
		m.ended("delivered", "", `{"disposition":"preflight_abandoned"}`)
		m.money(0, 0)
	})
	t.Run("before the deadline", func(t *testing.T) {
		m := openModelCall(t, &routerHTTP{}, "a", 3, crashAt("begin"))
		m.dispatch()
		m.configure(3, nil)
		q := m.request()
		// A different worker can still have the call, so nothing ends it yet.
		if _, e := m.s.gateways["model"].Transport.(integration.AccountingTransport).ReconcileAccounting(ctx, q, false); !errors.Is(e, core.ErrNotFound) {
			t.Fatal(e)
		}
		if _, e := readModel(ctx, m.s.pool, q, m.s.gateways["model"].ConfigurationDigest); !errors.Is(e, core.ErrNotFound) {
			t.Fatal("the call ended before its deadline", e)
		}
	})
	t.Run("after the delivery", func(t *testing.T) {
		m := openModelCall(t, &routerHTTP{cut: true}, "a", 2, nil)
		m.await(6 * time.Second)
		q := m.request()
		late := integration.Terminal(q, "gen-1", "completed", "completed", "answer", integration.Usage{Input: 100, Output: 30, Total: 130, Micros: 467})
		if e := m.s.CompleteModel(ctx, q, m.s.gateways["model"].ConfigurationDigest, late); e != nil {
			t.Fatal(e)
		}
		if e := m.drain(); e != nil {
			t.Fatal(e)
		}
		m.ended("delivered", "reply_lost", lostEvent)
		m.money(467, 0)
	})
}

// Intent: an operator can end a call with no generation ID, and an agent that still waits for it hears about it.
// Fault: no worker polls the call at its deadline, and the 16 lookups are over.
// Witness: the inbox and the budget. Verdict: one event with the disposition of the settlement, at the full reservation.
func TestOperatorSettlementReachesTheWaitingAgent(t *testing.T) {
	m := openModelCall(t, &routerHTTP{fail: "402", noID: true}, "a", 2, nil)
	m.open()
	q := m.request()
	c := settleMaximumCommand(t, m.s, q)
	m.pastDeadline()
	m.exec(`UPDATE model_reconcile_schedule SET attempts=16`)
	recoveryHTTP(m.s).post(t, "operator", c, 202)
	m.ended("delivered", "", `{"disposition":"model_reserved_maximum"}`)
	m.money(3890, 0)
	m.p = m.decide("a")
}

// Intent: an operator can finish the accounting of a call that is over, also when all its automatic passes failed.
// Fault: a recovery hold used the 16 passes. Witness: the schedule, the budget and the inbox.
// Verdict: one more pass from model_rearm settles the call and removes its schedule. It sends no request.
func TestRearmFinishesACallThatIsOver(t *testing.T) {
	for _, c := range []struct {
		state, event string
		used         int64
	}{{"terminal", completeEvent, 467}, {"counting", `{"disposition":"preflight_abandoned"}`, 0}} {
		t.Run(c.state, func(t *testing.T) {
			ctx := context.Background()
			var m *modelCall
			if c.state == "terminal" {
				m = completeOpen(t, "a")
			} else {
				m = openModelCall(t, &routerHTTP{}, "a", 3, crashAt("dispatch"))
				m.dispatch()
			}
			m.pastDeadline()
			m.exec(`UPDATE model_reconcile_schedule SET attempts=16`)
			raw, _ := json.Marshal(m.request())
			proof := recoveryProof("rearm", "repair", m.k, "gateway-"+m.p.ID, c.state, program.Digest(raw))
			proof.Agent = "a"
			activation := fixtureActivation()
			activation.Evidence = []recovery.Evidence{proof}
			if e := m.s.ConfigureRecovery(ctx, activation); e != nil {
				t.Fatal(e)
			}
			posts := m.wire.seen()
			recoveryHTTP(m.s).post(t, "operator", recovery.Command{OperationID: "rearm", IdempotencyKey: "rearm", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "model_rearm", Reason: "finish the accounting", EvidenceReference: "rearm", Scope: m.k, Agent: "a", Attempt: "gateway-" + m.p.ID, ExpectedState: c.state, Allowance: 1}, 202)
			if e := m.drain(); e != nil {
				t.Fatal(e)
			}
			m.ended("delivered", "", c.event)
			m.money(c.used, 0)
			var left int
			if e := m.s.pool.QueryRow(ctx, `SELECT count(*) FROM model_reconcile_schedule`).Scan(&left); e != nil || left != 0 || m.wire.seen() != posts {
				t.Fatal(left, m.wire.seen(), e)
			}
		})
	}
}

// Intent: a finished agent stays finished.
// Fault: an agent finishes and calls a model in one decision, and the run is paused between the two.
// Witness: the status of the agent, the requests and the inbox of the recipient. Verdict: the agent stays finished and takes
// no more steps. A finished agent has no authority for a model call, so the recipient hears that nothing was sent.
func TestPauseDoesNotRestartAFinishedAgent(t *testing.T) {
	ctx := context.Background()
	m := openModelCall(t, &routerHTTP{}, "b", 5, nil)
	m.exec(`UPDATE agent_states SET status='finished',reason='explicit_finish' WHERE agent='a'`)
	if _, e := m.s.Accept(ctx, m.k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
		t.Fatal(e)
	}
	m.dispatch()
	m.status("a", "finished", "explicit_finish")
	if _, e := m.s.Accept(ctx, m.k, policyCommand("resume", 2, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)); e != nil {
		t.Fatal(e)
	}
	m.reclaim()
	m.await(6 * time.Second)
	m.ended("delivered", "", `{"disposition":"admission_denied"}`)
	m.posts(0)
	if n, e := m.s.NextInput(ctx, m.a); e != nil || !n.Closed {
		t.Fatal("a finished agent got a step", n, e)
	}
	m.status("a", "finished", "explicit_finish")
}

// toolCall is a sent call to a gateway with no accounting lookup. Its result is ready after the call of the function.
// The call has the useful time of seconds, or the time of the step for 0.
func toolCall(t *testing.T, seconds int) (*modelCall, func()) {
	t.Helper()
	s, _ := database(t)
	g := &progressGatewayFixture{started: make(chan struct{}), delay: time.Hour}
	h := httptest.NewServer(g)
	t.Cleanup(h.Close)
	m := &modelCall{T: t, s: s, recipient: "b"}
	cfg := gatewayProgressConfig(h)
	cfg.DeadlineSeconds = seconds
	m.k, m.a, m.p = progressGatewaySetup(t, s, cfg)
	if p := m.dispatch(); p.State != runtimewire.Running {
		t.Fatal(p)
	}
	return m, func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.ready = time.Now().Add(-time.Second)
	}
}

// Intent: a tool result that is there reaches its recipient, and a recipient that cannot take it does not stop the sender.
// Fault: the run is paused, or the recipient changes, while the call is open.
// Witness: the action, the inbox, the budget and the next input of the sender. Verdict: the table.
func TestToolResultAfterAChangeOfTheRun(t *testing.T) {
	ctx := context.Background()
	event := ` {"answer":42} `
	for _, c := range []struct {
		name, state, reason string
		change              func(*modelCall)
		events              []string
	}{
		{"pause", "delivered", "", func(m *modelCall) {
			if _, e := m.s.Accept(ctx, m.k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
				m.Fatal(e)
			}
		}, []string{event}},
		{"blocked recipient", "delivered", "", func(m *modelCall) {
			if _, e := m.s.AppendEvent(ctx, m.k, "b", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
				m.Fatal(e)
			}
			m.block(activationFor(m.k, "b", 1))
		}, []string{event}},
		{"finished recipient", "failed", "recipient_terminal", func(m *modelCall) { m.exec(`UPDATE agent_states SET status='finished' WHERE agent='b'`) }, nil},
		{"full inbox", "failed", "recipient_capacity_exhausted", func(m *modelCall) { m.exec(`UPDATE agent_states SET next_sequence=100 WHERE agent='b'`) }, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, ready := toolCall(t, 0)
			c.change(m)
			ready()
			if p := m.dispatch(); p.State != runtimewire.Completed {
				t.Fatal(p)
			}
			m.ended(c.state, c.reason, c.events...)
			m.money(2, 0)
			if n, e := m.s.NextInput(ctx, m.a); e != nil || !n.Closed {
				t.Fatal("the sender did not go on", n, e)
			}
			if g, e := m.s.Agent(ctx, m.k, "a"); e != nil || g.Status == "blocked" {
				t.Fatal(fmt.Sprint(g.Status, g.Reason), e)
			}
		})
	}
}

// Intent: a tool result has its value until the deadline of the call only. Fault: the worker stops after it saved the
// result, and the next worker comes after the deadline. Witness: the action, the inbox and the budget.
// Verdict: the recipient gets nothing, the cost is settled and the sender goes on.
func TestToolResultAfterItsDeadlineIsNotDelivered(t *testing.T) {
	ctx := context.Background()
	m, _ := toolCall(t, 2)
	q := m.request()
	result := runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest, Response: []byte(`{"answer":42}`), ResponseDigest: program.Digest([]byte(`{"answer":42}`)), Usage: core.Budget{Micros: 2}}
	raw, _ := json.Marshal(result)
	m.exec(`UPDATE gateway_attempts SET state='result',result=$1`, raw)
	m.pastDeadline()
	if p := m.dispatch(); p.State != runtimewire.Completed {
		t.Fatal(p)
	}
	m.ended("fenced", "gateway_result_quarantined")
	m.money(2, 0)
	if n, e := m.s.NextInput(ctx, m.a); e != nil || !n.Closed {
		t.Fatal("the sender did not go on", n, e)
	}
}

// Intent: a refused lookup never hides a tool call that can be paid.
// Fault: a worker that does not know the target gets the open call of a run that is cancelled or whose time is over.
// Witness: the action and the budget, then a dispatch by a worker that knows the target. Verdict: the agent is blocked, the
// action stays open and the reservation stays held. A later lookup can still settle the cost.
func TestRefusedLookupKeepsTheToolCallOpen(t *testing.T) {
	for _, reason := range []string{"cancelled", "duration_exhausted"} {
		t.Run(reason, func(t *testing.T) {
			m, ready := toolCall(t, 0)
			if reason == "cancelled" {
				fenceRetention(t, m.s, m.k)
			} else {
				m.exec(`UPDATE agent_step_grants SET deadline=clock_timestamp()`)
			}
			known := m.s.gateways
			m.s.gateways = nil
			m.dispatch()
			m.status("a", "blocked", reason)
			m.ended("pending", "")
			m.money(0, 5)
			m.s.gateways = known
			ready()
			m.dispatch()
			m.ended("fenced", "gateway_result_quarantined")
			m.money(2, 0)
		})
	}
}

// Intent: a pause does not stop a step that is already running.
// Fault: the run is paused, and a reply for agent "b" comes while "b" works on its first event.
// Witness: the decision of the running step, and the next input after the resume.
// Verdict: the store takes the decision. The agent then stops for the pause, and it reads the reply after the resume.
func TestReplyInAPauseKeepsTheRunningStep(t *testing.T) {
	ctx := context.Background()
	m := completeOpen(t, "b")
	if _, e := m.s.AppendEvent(ctx, m.k, "b", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	b := activationFor(m.k, "b", 1)
	if n, e := m.s.NextInput(ctx, b); e != nil || n.Input.Event.Kind != "start" {
		t.Fatal(n, e)
	}
	if _, e := m.s.Accept(ctx, m.k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
		t.Fatal(e)
	}
	n, e := m.s.NextInput(ctx, b) // The workflow takes the admitted step again after each change of the policy.
	if e != nil || n.Input.Event.Kind != "start" {
		t.Fatal(n, e)
	}
	m.pastDeadline()
	m.dispatch()
	m.ended("delivered", "", completeEvent)
	if _, e = m.s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`)}); e != nil {
		t.Fatal("the running step lost its decision", e)
	}
	if n, e = m.s.NextInput(ctx, b); e != nil || !n.Closed {
		t.Fatal(n, e)
	}
	m.status("b", "held", "paused")
	if _, e = m.s.Accept(ctx, m.k, policyCommand("resume", 2, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)); e != nil {
		t.Fatal(e)
	}
	if n, e = m.s.NextInput(ctx, activationFor(m.k, "b", 2)); e != nil || n.Input.Event.Kind != "gateway_result" {
		t.Fatal(n, e)
	}
}

// Intent: a short pause just before a call does not block the agent.
// Fault: the worker sees the pause, and the resume commits before the worker finds why the call was refused. A lock on the
// row of the run puts the worker first and the resume second.
// Witness: the requests, the action and the status. Verdict: the call starts after the resume, one time.
func TestResumeThatRacesARefusedCall(t *testing.T) {
	ctx := context.Background()
	m := openModelCall(t, &routerHTTP{}, "a", 5, nil)
	if _, e := m.s.Accept(ctx, m.k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
		t.Fatal(e)
	}
	lock, e := m.s.pool.Begin(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer lock.Rollback(ctx)
	var holder int
	if e = lock.QueryRow(ctx, `SELECT pg_backend_pid() FROM experiments FOR UPDATE`).Scan(&holder); e != nil {
		t.Fatal(e)
	}
	waiter := func(blocker int) (pid int) {
		t.Helper()
		for range 200 {
			if m.s.pool.QueryRow(ctx, `SELECT pid FROM pg_stat_activity WHERE $1::int=ANY(pg_blocking_pids(pid)) LIMIT 1`, blocker).Scan(&pid) == nil {
				return pid
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("no waiter")
		return 0
	}
	worker, resume := make(chan error, 1), make(chan error, 1)
	held := false
	go func() {
		done, e := m.s.DispatchAction(ctx, m.a)
		held = done
		worker <- e
	}()
	first := waiter(holder)
	go func() {
		_, e := m.s.Accept(ctx, m.k, policyCommand("resume", 2, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`))
		resume <- e
	}()
	waiter(first)
	if e = lock.Rollback(ctx); e != nil {
		t.Fatal(e)
	}
	if e = <-resume; e != nil {
		t.Fatal(e)
	}
	var open *runtimewire.ProgressError
	if e = <-worker; e != nil && !errors.As(e, &open) {
		t.Fatal("the worker blocks the agent", e)
	}
	if held {
		m.reclaim() // The worker was late and saw the pause as a pause.
	}
	m.await(6 * time.Second)
	m.ended("delivered", "", completeEvent)
	m.posts(1)
}
