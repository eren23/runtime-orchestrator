package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

const answerEvent = ` {"answer":42} `

// openTool is a sent call of agent "a" to a tool that does not answer. The reply goes to agent "b". The time limit of the
// call is seconds, or the time of the step for 0. The function change can give the tool a different fault.
func openTool(t *testing.T, seconds int, change func(*runtimewire.GatewayConfig, *progressGatewayFixture)) (*modelCall, *progressGatewayFixture, *httptest.Server) {
	t.Helper()
	s, _ := database(t)
	g := &progressGatewayFixture{started: make(chan struct{}), delay: time.Hour}
	h := httptest.NewServer(g)
	t.Cleanup(h.Close)
	m := &modelCall{T: t, s: s, recipient: "b"}
	cfg := gatewayProgressConfig(h)
	cfg.DeadlineSeconds = seconds
	if change != nil {
		change(&cfg, g)
	}
	m.k, m.a, m.p = progressGatewaySetup(t, s, cfg)
	if seconds > 0 && seconds < 3 {
		// A worker waits for the end of such a short call. This worker is gone 300 ms after the request.
		ctx, stop := context.WithCancel(context.Background())
		defer stop()
		go func() {
			select {
			case <-g.started:
				time.Sleep(300 * time.Millisecond)
				stop()
			case <-ctx.Done():
			}
		}()
		_, _ = s.DispatchActionProgress(ctx, m.a)
		if g.invokes.Load() != 1 {
			t.Fatal("the worker sent no request")
		}
	} else if p := m.dispatch(); p.State != runtimewire.Running {
		t.Fatal(p)
	}
	return m, g, h
}

// expire moves the deadline of a call that has no time limit of its own. A real one ends with the time of the step.
func (c *modelCall) expire(left time.Duration) {
	c.Helper()
	q := c.request()
	at := time.Now().Add(left)
	q.Deadline = &at
	raw, _ := json.Marshal(q)
	c.exec(`UPDATE gateway_attempts SET request=$1`, raw)
}

// save writes the result of the call as a worker does that stops before the delivery.
func (c *modelCall) save() {
	c.Helper()
	q := c.request()
	raw, _ := json.Marshal(runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest, Response: []byte(answerEvent), ResponseDigest: program.Digest([]byte(answerEvent)), Usage: core.Budget{Micros: 2}})
	c.exec(`UPDATE gateway_attempts SET state='result',result=$1`, raw)
}

func (c *modelCall) senderGoesOn() {
	c.Helper()
	if n, e := c.s.NextInput(context.Background(), c.a); e != nil || !n.Closed {
		c.Fatal("the sender did not go on", n, e)
	}
}

// Intent: an agent hears about each call to a tool with a time limit, also when nobody knows what the tool did.
// Fault: the tool lost the call, has no lookup, is gone, or says that the call failed.
// Witness: the requests to the tool, the inbox, the budget and the next input of the sender.
// Verdict: no answer before the deadline blocks the agent. At the deadline, the recipient gets one reply_lost event. The tool
// gets one request, and the reservation stays held. A tool that says "failed" ends the call at once.
func TestTimedToolCallWithNoReplyEndsAtTheDeadline(t *testing.T) {
	for _, c := range []struct {
		name   string
		change func(*runtimewire.GatewayConfig, *progressGatewayFixture)
	}{
		{"lost by the tool", func(_ *runtimewire.GatewayConfig, g *progressGatewayFixture) { g.never = true }},
		{"no lookup", func(cfg *runtimewire.GatewayConfig, _ *progressGatewayFixture) { cfg.Reconcile = false }},
		{"tool is gone", nil},
		{"failed", nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, g, h := openTool(t, 4, c.change)
			switch c.name {
			case "tool is gone":
				h.Close()
			case "failed":
				g.mu.Lock()
				g.failed = true
				g.mu.Unlock()
			}
			at := m.await(6 * time.Second)
			if late := at.Sub(m.deadline()); (late < 0) != (c.name == "failed") || late > time.Second {
				t.Fatal("the call ended at the wrong time", late)
			}
			m.ended("delivered", "reply_lost", lostEvent)
			m.money(0, 5)
			if g.invokes.Load() != 1 {
				t.Fatal("requests", g.invokes.Load())
			}
			m.senderGoesOn()
		})
	}
}

// Intent: a tool can use its complete time limit. Fault: the workflow slept through the last seconds of the call, so no poll
// saw the result. In one case, the result came after the limit, and in one case, the tool does not answer the last lookup.
// Witness: the inbox, the budget and the requests to the tool. Verdict: a worker that has the call at its deadline, or later,
// looks one more time. The recipient gets the result, and the cost is settled. The tool gets no second request.
func TestTimedToolResultInTheLastSecondsIsDelivered(t *testing.T) {
	for _, c := range []struct {
		name  string
		delay time.Duration
		poll  time.Duration // relative to the deadline
		gone  bool
	}{
		{"poll before the deadline", 2300 * time.Millisecond, -1500 * time.Millisecond, false},
		{"poll after the deadline", 2300 * time.Millisecond, 100 * time.Millisecond, false},
		{"late result", 3400 * time.Millisecond, 700 * time.Millisecond, false},
		{"no answer", 2300 * time.Millisecond, 100 * time.Millisecond, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, g, h := openTool(t, 3, func(_ *runtimewire.GatewayConfig, g *progressGatewayFixture) { g.delay = c.delay })
			time.Sleep(time.Until(m.deadline().Add(c.poll)))
			if c.gone {
				h.Close()
			}
			if p := m.dispatch(); p.State != runtimewire.Completed {
				t.Fatal(p)
			}
			if c.gone {
				m.ended("delivered", "reply_lost", lostEvent)
				m.money(0, 5)
			} else {
				m.ended("delivered", "", answerEvent)
				m.money(2, 0)
			}
			if g.invokes.Load() != 1 {
				t.Fatal("requests", g.invokes.Load())
			}
		})
	}
}

// Intent: a tool that breaks the contract does not stop the agent. Fault: each reply of the tool is not valid.
// Witness: the state of each poll, the inbox and the budget. Verdict: such a reply counts as no reply. The recipient gets one
// reply_lost event at the deadline, and the reservation stays held. With no time limit, the reply is an error, as before.
func TestToolReplyThatBreaksTheContract(t *testing.T) {
	for name, change := range map[string]func(*runtimewire.GatewayProgress){
		"response too large": func(p *runtimewire.GatewayProgress) {
			p.Result.Response, _ = json.Marshal(strings.Repeat("x", 20000))
			p.Result.ResponseDigest = program.Digest(p.Result.Response)
		},
		"cost above the reservation": func(p *runtimewire.GatewayProgress) { p.Result.Usage.Micros = 6 },
		"different deadline":         func(p *runtimewire.GatewayProgress) { p.Progress.Deadline = p.Progress.Deadline.Add(time.Millisecond) },
	} {
		for _, seconds := range []int{4, 0} {
			t.Run(fmt.Sprint(name, " ", seconds), func(t *testing.T) {
				m, g, _ := openTool(t, seconds, nil)
				g.mu.Lock()
				g.ready, g.change = time.Now(), change
				g.mu.Unlock()
				if seconds == 0 {
					if _, e := m.s.DispatchActionProgress(context.Background(), m.a); !errors.Is(e, core.ErrInvalid) && !errors.Is(e, core.ErrConflict) {
						t.Fatal(e)
					}
					m.ended("pending", "")
				} else {
					if at := m.await(7 * time.Second); at.Before(m.deadline()) {
						t.Fatal("the call ended before its deadline")
					}
					m.ended("delivered", "reply_lost", lostEvent)
					m.senderGoesOn()
				}
				m.money(0, 5)
			})
		}
	}
}

// Intent: the end of a call and its cost are one fact. Fault: the worker stops while it settles the cost. The run is then
// cancelled, so no worker comes back to the call. Witness: the attempt, the budget and the command close_for_retention.
// Verdict: no result is saved without its cost. A call that was not sent is free, and the run can close. A sent call stays
// open, and the operator can settle it. Then the run can close.
func TestCrashDuringTheSettlementOfAToolCall(t *testing.T) {
	ctx := context.Background()
	for _, sent := range []bool{false, true} {
		t.Run(fmt.Sprint("sent ", sent), func(t *testing.T) {
			s, _ := database(t)
			g := &progressGatewayFixture{started: make(chan struct{})}
			h := httptest.NewServer(g)
			defer h.Close()
			m := &modelCall{T: t, s: s, recipient: "b"}
			cfg := gatewayProgressConfig(h)
			cfg.DeadlineSeconds = 1
			m.k, m.a, m.p = progressGatewaySetup(t, s, cfg)
			if !sent {
				if _, _, _, e := s.reserveGateway(ctx, m.a, m.p); e != nil {
					t.Fatal(e)
				}
				m.pastDeadline()
			}
			m.exec(`CREATE FUNCTION fail_settlement() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$; CREATE TRIGGER fail_settlement BEFORE UPDATE OF actual_micros ON effects FOR EACH ROW EXECUTE FUNCTION fail_settlement()`)
			if _, e := s.DispatchActionProgress(ctx, m.a); e == nil {
				t.Fatal("no fault")
			}
			m.exec(`DROP TRIGGER fail_settlement ON effects`)
			var saved bool
			if e := s.pool.QueryRow(ctx, `SELECT result IS NOT NULL FROM gateway_attempts`).Scan(&saved); e != nil || saved {
				t.Fatal("a result with no cost", saved, e)
			}
			m.block(m.a)
			fenceRetention(t, s, m.k)
			if sent {
				m.close(core.ErrDenied)
				m.expire(-11 * time.Second)
				recoveryHTTP(s).post(t, "operator", settleToolCommand(t, s, m.request(), "dispatched"), 202)
				m.money(5, 0)
			}
			m.close(nil)
			if sent != (g.invokes.Load() == 1) {
				t.Fatal("requests", g.invokes.Load())
			}
		})
	}
}

// slowTool answers each request after a time. It has no lookup.
type slowTool struct {
	runtimewire.GatewayTransport
	delay  time.Duration
	during func()
	calls  []string
}

func (g *slowTool) InvokeProgress(ctx context.Context, q runtimewire.GatewayRequest) (p runtimewire.GatewayProgress, e error) {
	g.calls = append(g.calls, q.Key)
	select {
	case <-ctx.Done():
		return p, runtimewire.ErrUnknown
	case <-time.After(g.delay):
	}
	g.during()
	p.Progress = runtimewire.Progress{Version: 1, State: runtimewire.Completed, Deadline: *q.Deadline}
	p.Result = runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest, Response: []byte(answerEvent), ResponseDigest: program.Digest([]byte(answerEvent)), Usage: core.Budget{Micros: 2}}
	return p, nil
}
func (g *slowTool) LookupProgress(context.Context, runtimewire.GatewayRequest) (p runtimewire.GatewayProgress, e error) {
	return p, runtimewire.ErrUnknown
}

// Intent: one slow call does not use the time of the next one. An activity has 10 s, and a tool has 5 s for one answer.
// Fault: a decision has three calls to a tool that needs 4.2 s for each answer and has no lookup. In one case, the time limit
// of the run goes below its age during the first call. In one case, the step has no time left after the first call.
// Witness: the requests, the time, the progress for the workflow, the budget and the agent.
// Verdict: each request starts in an activity that has the time for it, and the workflow has the time of the step. A lower
// limit of the run does not stop the step. After the end of the step, no request leaves, and the agent has the correct reason.
func TestSlowToolCallsOfOneDecisionGetTheirTime(t *testing.T) {
	for name, during := range map[string]string{
		"normal":          `SELECT 1`,
		"lower limit":     `UPDATE experiments SET execution_created_at=execution_created_at-interval '1 day'`,
		"end of the step": `UPDATE agent_step_grants SET deadline=clock_timestamp()-interval '1 second'`,
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := database(t)
			m := &modelCall{T: t, s: s, recipient: "b"}
			g := &slowTool{delay: 4200 * time.Millisecond, during: func() { m.exec(during) }}
			cfg := runtimewire.GatewayConfig{ProgressVersion: 1, DeadlineSeconds: 60, ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Transport: g}
			m.k, m.a, m.p = progressGatewaySetup(t, s, cfg)
			m.exec(`UPDATE agent_states SET action_policy=jsonb_set(action_policy,'{gateway_uses}','3') WHERE agent='a'`)
			for i := 1; i < 3; i++ {
				p := m.p
				p.ID = program.ActionID("d", i)
				m.exec(`INSERT INTO proposed_actions(org,run,agent,decision,action,action_index,payload) SELECT org,run,agent,decision,$1,$2,$3 FROM proposed_actions WHERE action=$4`, p.ID, i, actionBytes(p), m.p.ID)
			}
			if name == "end of the step" {
				if p := m.dispatch(); p.State != runtimewire.Completed || len(g.calls) != 1 {
					t.Fatal(p, g.calls)
				}
				m.status("a", "blocked", "duration_exhausted")
				m.money(2, 0)
				return
			}
			var step time.Time
			if e := s.pool.QueryRow(context.Background(), `SELECT deadline FROM agent_step_grants WHERE agent='a'`).Scan(&step); e != nil {
				t.Fatal(e)
			}
			names := map[string]bool{}
			for i := 1; i <= 3; i++ {
				start := time.Now()
				p := m.dispatch()
				if used := time.Since(start); len(g.calls) != i || used > 6*time.Second {
					t.Fatal("one activity sent more than one slow request", g.calls, used)
				}
				if i == 3 {
					if p.State != runtimewire.Completed {
						t.Fatal(p)
					}
				} else if p.State != runtimewire.Running || !p.Deadline.Equal(step) || p.Operation == "" || names[p.Operation] || p.Validate() != nil {
					t.Fatal("the workflow cannot go on", p, step)
				}
				names[p.Operation] = true
			}
			m.money(6, 0)
			if name == "normal" {
				m.ended("delivered", "", answerEvent, answerEvent, answerEvent)
				m.senderGoesOn()
			}
		})
	}
}

// Intent: the answer of a tool is not lost when the database is slow. Fault: another worker holds the run while the answer
// comes, and the activity ends before the run is free. The tool has no lookup. Witness: the attempt and the budget while the run
// is held and after it. Verdict: no result is saved while another worker can end the call. Then the result is saved with its cost.
func TestToolAnswerOutlivesItsActivity(t *testing.T) {
	ctx := context.Background()
	s, _ := database(t)
	m := &modelCall{T: t, s: s, recipient: "b"}
	free := make(chan struct{})
	held := make(chan struct{})
	g := &slowTool{during: func() {
		tx, e := s.pool.Begin(ctx)
		if e != nil {
			t.Error(e)
			return
		}
		if _, e = tx.Exec(ctx, `SELECT 1 FROM experiments FOR SHARE`); e != nil {
			t.Error(e)
		}
		close(held)
		go func() { <-free; _ = tx.Rollback(ctx) }()
	}}
	cfg := runtimewire.GatewayConfig{ProgressVersion: 1, DeadlineSeconds: 60, ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Transport: g}
	m.k, m.a, m.p = progressGatewaySetup(t, s, cfg)
	short, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	done := make(chan struct{})
	go func() { defer close(done); _, _ = s.DispatchActionProgress(short, m.a) }()
	<-held
	<-short.Done()
	time.Sleep(200 * time.Millisecond)
	m.money(0, 5)
	close(free)
	<-done
	m.money(2, 0)
	m.dispatch()
	m.ended("delivered", "", answerEvent)
	if len(g.calls) != 1 {
		t.Fatal("requests", g.calls)
	}
}

// Intent: a call that was never sent costs nothing, and the agent hears about it.
// Fault: the worker stops after the reservation and before the request, and the next worker comes after the deadline. In the
// other cases, the database is or was in a recovery hold, or it is a restored one. It can have lost the record of the request.
// Witness: the requests to the tool, the inbox and the budget. Verdict: no request leaves. The recipient gets one event, and
// the reservation is free again. In the other cases, the call stays open and its reservation stays held.
func TestTimedToolCallThatWasNotSentCostsNothing(t *testing.T) {
	ctx := context.Background()
	for name, hold := range map[string]string{
		"normal":       "",
		"hold":         `UPDATE recovery_authority SET held=true`,
		"after a hold": `UPDATE recovery_authority SET generation=generation+2`,
		"restored":     `UPDATE recovery_authority SET epoch=epoch+1`,
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := database(t)
			g := &progressGatewayFixture{started: make(chan struct{}), delay: time.Hour}
			h := httptest.NewServer(g)
			defer h.Close()
			m := &modelCall{T: t, s: s, recipient: "b"}
			cfg := gatewayProgressConfig(h)
			cfg.DeadlineSeconds = 1
			m.k, m.a, m.p = progressGatewaySetup(t, s, cfg)
			if _, _, state, e := s.reserveGateway(ctx, m.a, m.p); e != nil || state != "reserved" {
				t.Fatal(state, e)
			}
			m.money(0, 5)
			m.pastDeadline()
			if hold != "" {
				m.exec(hold)
				if _, e := s.DispatchActionProgress(ctx, m.a); !errors.Is(e, core.ErrDenied) {
					t.Fatal(e)
				}
				m.ended("pending", "")
				m.money(0, 5)
			} else {
				m.dispatch()
				m.ended("delivered", "", `{"disposition":"preflight_abandoned"}`)
				m.money(0, 0)
				m.senderGoesOn()
			}
			if g.invokes.Load() != 0 {
				t.Fatal("requests", g.invokes.Load())
			}
		})
	}
}

// Intent: only a call that nobody sent is free. Fault: two workers see the reservation. One sends the request, and the other
// is slow and comes after the deadline. Witness: the answer of the claim, the action and the budget.
// Verdict: the slow worker does not win, and it does not end the call.
func TestSlowWorkerDoesNotFreeASentCall(t *testing.T) {
	m, _, _ := openTool(t, 2, nil)
	m.pastDeadline()
	if won, result, e := m.s.claimGateway(context.Background(), m.a, m.p, m.s.gateways["model"], m.request()); e != nil || won || result != nil {
		t.Fatal(won, string(result), e)
	}
	m.ended("pending", "")
	m.money(0, 5)
}

// Intent: a saved result is known, and its cost is known. Fault: the worker stops after it saved the result, and the next
// worker comes after the deadline. Witness: the action, the inbox and the budget.
// Verdict: with a time limit, the recipient gets the result. With no time limit, the time of the step is over, so the
// recipient gets nothing. In the two cases, the cost is settled and the sender goes on.
func TestToolResultThatWasSavedBeforeTheDeadline(t *testing.T) {
	t.Run("time limit", func(t *testing.T) {
		m, _, _ := openTool(t, 2, nil)
		m.save()
		m.pastDeadline()
		m.dispatch()
		m.ended("delivered", "", answerEvent)
		m.money(2, 0)
		m.senderGoesOn()
	})
	t.Run("no time limit", func(t *testing.T) {
		m, _, _ := openTool(t, 0, nil)
		m.save()
		m.expire(-time.Second)
		m.dispatch()
		m.ended("fenced", "gateway_result_quarantined")
		m.money(2, 0)
		m.senderGoesOn()
	})
}

// Intent: two workers never give two different ends to one call. Fault: one worker saves the result just before another
// worker ends the call as lost, or just after it. Witness: the inbox and the budget.
// Verdict: a result that was saved first reaches the recipient. A result that comes second settles the cost and gives no event.
func TestTimedToolResultThatRacesTheEnd(t *testing.T) {
	ctx := context.Background()
	t.Run("before", func(t *testing.T) {
		m, _, _ := openTool(t, 2, nil)
		m.pastDeadline()
		m.save()
		if e := m.s.deliverLostReply(ctx, m.request(), ""); !errors.Is(e, errReplyLost) {
			t.Fatal(e)
		}
		m.ended("pending", "")
		m.dispatch()
		m.ended("delivered", "", answerEvent)
		m.money(2, 0)
	})
	t.Run("after", func(t *testing.T) {
		m, _, _ := openTool(t, 2, nil)
		m.await(6 * time.Second)
		m.save()
		if _, e := m.s.dispatchGateway(ctx, m.a, m.p); e != nil {
			t.Fatal(e)
		}
		m.ended("delivered", "reply_lost", lostEvent)
		m.money(2, 0)
	})
}

// Intent: only an agent that may still act gets the event. Fault: the run is paused or cancelled, or the gateway is
// revoked, while the call is open. Witness: the action, the inbox and the budget. Verdict: the event does not wait for the
// resume. After a cancel or a revoke, no event comes. The reservation stays held in each case.
func TestTimedToolCallAfterAChangeOfTheRun(t *testing.T) {
	for change, end := range map[string][]string{"pause": {"delivered", "reply_lost", lostEvent}, "cancel": {"fenced", "gateway_result_quarantined"}, "revoke": {"fenced", "gateway_result_quarantined"}} {
		t.Run(change, func(t *testing.T) {
			m, _, _ := openTool(t, 2, nil)
			switch change {
			case "pause":
				if _, e := m.s.Accept(context.Background(), m.k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
					t.Fatal(e)
				}
			case "cancel":
				fenceRetention(t, m.s, m.k)
			case "revoke":
				m.exec(`UPDATE agent_states SET action_policy='{"role":"worker"}' WHERE agent='a'`)
			}
			m.await(6 * time.Second)
			m.ended(end[0], end[1], end[2:]...)
			m.money(0, 5)
		})
	}
}

// Intent: a worker with no free place ends a call at its deadline. Fault: other calls use each place of the worker.
// Witness: the answers of the activity and the inbox. Verdict: long before the deadline, the call waits for a place. Close to
// the deadline, the answer "busy" would block the agent, so the worker ends the call with no place.
func TestFullWorkerEndsATimedToolCall(t *testing.T) {
	ctx := context.Background()
	m, _, _ := openTool(t, 4, nil)
	acts := execution.Activities{Store: m.s, Gate: capacity.NewGate(1, 1)}
	free, _ := acts.Gate.Try("org")
	defer free()
	time.Sleep(time.Until(m.deadline()) - 2500*time.Millisecond)
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy == nil || !time.Now().Before(m.deadline()) {
		t.Fatal("before the deadline", r, e)
	}
	time.Sleep(time.Until(m.deadline()) - 300*time.Millisecond)
	if r, e := acts.ExecutionDispatchScheduled(ctx, m.a); e != nil || r.Busy != nil || time.Now().Before(m.deadline()) {
		t.Fatal("close to the deadline", r, e)
	}
	m.ended("delivered", "reply_lost", lostEvent)
	m.money(0, 5)
}

// timedTool is the configuration of the tool in the crash test. Each process uses it.
func timedTool(url string) runtimewire.GatewayConfig {
	return runtimewire.GatewayConfig{ProgressVersion: 1, DeadlineSeconds: 6, ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Reconcile: true, Transport: runtimewire.GatewayHTTP{URL: url}}
}

// Intent: a crash during a call to a tool does not stop the agents.
// Preconditions: a real worker process, PostgreSQL and Temporal. The tool runs in the test process.
// Fault: SIGKILL of the worker after the tool accepted the request. The tool does not know the call any more.
// Witness: the workflow, the requests to the tool, the inbox, the two agents and the budget.
// Verdict: the workflow of the sender completes with no operator and no retry. The recipient gets one reply_lost event.
// The tool gets one request, and the reservation stays held.
func TestRealCrashDuringAToolCallDoesNotStopTheAgent(t *testing.T) {
	s, dsn, ctx, tc := activationServices(t)
	g := &progressGatewayFixture{started: make(chan struct{}), never: true}
	h := httptest.NewServer(g)
	defer h.Close()
	m := &modelCall{T: t, s: s, recipient: "b"}
	m.k, m.a, m.p = progressGatewaySetup(t, s, timedTool(h.URL))
	killed := startWorkerProcessWithGate(t, ctx, dsn, s.cell, os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS"), "tool="+h.URL)
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "test", Lease: 3 * time.Second}
	if e := d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	select {
	case <-g.started:
	case <-ctx.Done():
		t.Fatal("the tool got no request", ctx.Err())
	}
	killed.stop()
	startWorkerProcessWithGate(t, ctx, dsn, s.cell, os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS"), "tool="+h.URL)
	if e := tc.GetWorkflow(ctx, m.a.ID(), "").Get(ctx, nil); e != nil {
		v, _ := s.Agent(ctx, m.k, "a")
		t.Fatalf("the agent is %s with the reason %q: %v", v.Status, v.Reason, e)
	}
	m.ended("delivered", "reply_lost", lostEvent)
	m.money(0, 5)
	var retries int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_retries`).Scan(&retries); e != nil || retries != 0 || g.invokes.Load() != 1 {
		t.Fatal(retries, g.invokes.Load(), e)
	}
	m.status("a", "idle", "")
	for taken := 0; taken != 1; time.Sleep(100 * time.Millisecond) {
		if e := d.Once(ctx); e != nil && !errors.Is(e, core.ErrNotFound) {
			t.Fatal("the recipient did not take the event", e)
		}
		if e := s.pool.QueryRow(ctx, `SELECT consumed_cursor FROM agent_states WHERE agent='b'`).Scan(&taken); e != nil {
			t.Fatal("the recipient did not take the event", e)
		}
	}
}

// Intent: the polls of the workflow do not hide a result. Preconditions: a real worker process, PostgreSQL and Temporal.
// Fault: none. The tool needs 4 s of its limit of 6 s, and the workflow has its last poll before that and the next one at the
// deadline. Witness: the workflow, the inbox and the budget. Verdict: the recipient gets the result with its cost.
func TestRealToolResultBetweenTwoPollsIsDelivered(t *testing.T) {
	s, dsn, ctx, tc := activationServices(t)
	g := &progressGatewayFixture{started: make(chan struct{}), delay: 4 * time.Second}
	h := httptest.NewServer(g)
	defer h.Close()
	m := &modelCall{T: t, s: s, recipient: "b"}
	m.k, m.a, m.p = progressGatewaySetup(t, s, timedTool(h.URL))
	startWorkerProcessWithGate(t, ctx, dsn, s.cell, os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS"), "tool="+h.URL)
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "test", Lease: 3 * time.Second}
	if e := d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	if e := tc.GetWorkflow(ctx, m.a.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	m.ended("delivered", "", answerEvent)
	m.money(2, 0)
	if g.invokes.Load() != 1 {
		t.Fatal("requests", g.invokes.Load())
	}
}

// settleToolCommand binds the protected proof for the call q in the state and gives the command that settles it.
func settleToolCommand(t *testing.T, s *Store, q runtimewire.GatewayRequest, state string) recovery.Command {
	t.Helper()
	raw, _ := json.Marshal(q)
	a := fixtureActivation()
	for ref, f := range map[string]func(*recovery.Evidence){
		"maximum_liability": func(*recovery.Evidence) {},
		"repair":            func(p *recovery.Evidence) { p.Kind = "repair" },
		"stale-digest":      func(p *recovery.Evidence) { p.Digest = program.Digest([]byte("another request")) },
		"other-agent":       func(p *recovery.Evidence) { p.Agent = "b" },
	} {
		proof := recoveryProof(ref, "maximum_liability", q.Scope, q.Key, state, program.Digest(raw))
		proof.Agent = q.Agent
		f(&proof)
		a.Evidence = append(a.Evidence, proof)
	}
	if e := s.ConfigureRecovery(context.Background(), a); e != nil {
		t.Fatal(e)
	}
	return recovery.Command{OperationID: "settle", IdempotencyKey: "settle", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "gateway_settle_maximum", Reason: "the tool lost the call", EvidenceReference: "maximum_liability", Scope: q.Scope, Agent: q.Agent, Attempt: q.Key, ExpectedState: state}
}

// Intent: an operator can end the liability of a tool call that nobody knows the end of, and its run can then close.
// Fault: the tool lost the call. The agent got the event, or it is blocked and its action is open. The call has a time limit
// or none. Witness: the budget, the action, the inbox, the attempt view and the command close_for_retention.
// Verdict: before the command, the close is refused. The command records the full reservation as the cost, never zero. It
// ends an open action. The same command again gives the same receipt. Then the close succeeds.
func TestOperatorSettlesALostToolCall(t *testing.T) {
	settled := `{"disposition":"gateway_reserved_maximum"}`
	for _, c := range []struct {
		name    string
		seconds int
		waits   bool
		end     []string
	}{
		{"after the event", 1, false, []string{"delivered", "reply_lost", lostEvent}},
		{"blocked agent", 1, true, []string{"delivered", "", settled}},
		{"blocked agent with no time limit", 0, true, []string{"delivered", "", settled}},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, g, _ := openTool(t, c.seconds, nil)
			view := func() map[string]any {
				t.Helper()
				views, e := m.s.AttemptMetadata(context.Background(), m.k, "a", "gateway", m.p.ID, 1, "")
				if e != nil || len(views) != 1 {
					t.Fatal(views, e)
				}
				return views[0]
			}
			if v := view(); v["next_action"] != "original_lookup_only" {
				t.Fatalf("before the deadline %+v", v)
			}
			if c.waits {
				m.block(m.a)
			}
			if c.seconds == 0 {
				m.expire(-time.Second)
			} else if m.pastDeadline(); !c.waits {
				m.dispatch()
				m.senderGoesOn()
			}
			m.expire(-8 * time.Second)
			if v := view(); v["next_action"] != "original_lookup_only" {
				t.Fatalf("during the last lookup %+v", v)
			}
			m.expire(-11 * time.Second)
			if v := view(); v["next_action"] != "operator_settle_reserved_maximum" || v["held_exposure"].(map[string]int64)["micros"] != 5 {
				t.Fatalf("held %+v", v)
			}
			api, command := recoveryHTTP(m.s), settleToolCommand(t, m.s, m.request(), "dispatched")
			first := api.post(t, "operator", command, 202)
			if string(first) != string(api.post(t, "operator", command, 202)) {
				t.Fatal("the same command changed the receipt")
			}
			m.ended(c.end[0], c.end[1], c.end[2:]...)
			m.money(5, 0)
			if v := view(); v["next_action"] != "none" || v["settlement_kind"] != "gateway_reserved_maximum" || v["billing_final"] != false {
				t.Fatalf("settled %+v", v)
			}
			fenceRetention(t, m.s, m.k)
			m.close(nil)
			if g.invokes.Load() != 1 {
				t.Fatal("requests", g.invokes.Load())
			}
		})
	}
}

// Intent: a worker that is slow cannot change a settled call. Fault: the result of the tool comes after the settlement.
// Witness: the budget and the inbox. Verdict: the worker gets a conflict, also when the cost is the same. The cost stays, and
// no second event comes. A worker that starts later finds the settlement and changes nothing.
func TestToolResultAfterItsSettlementIsAConflict(t *testing.T) {
	m, _, _ := openTool(t, 2, nil)
	m.await(6 * time.Second)
	m.expire(-11 * time.Second)
	q := m.request()
	recoveryHTTP(m.s).post(t, "operator", settleToolCommand(t, m.s, q, "dispatched"), 202)
	for _, cost := range []int64{2, 5} {
		late := runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest, Response: []byte(answerEvent), ResponseDigest: program.Digest([]byte(answerEvent)), Usage: core.Budget{Micros: cost}}
		if e := m.s.saveResult(context.Background(), q, late); !errors.Is(e, core.ErrConflict) {
			t.Fatal(cost, e)
		}
	}
	if _, e := m.s.dispatchGateway(context.Background(), m.a, m.p); e != nil {
		t.Fatal(e)
	}
	m.ended("delivered", "reply_lost", lostEvent)
	m.money(5, 0)
}

// Intent: the settlement applies only to a sent call to a tool, after its deadline, with its own exact proof.
// Fault: the table. Witness: the HTTP status, the budget and the command table.
// Verdict: each refusal changes no money and stores no command.
func TestSettlementOfAToolCallRefusals(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int
		change func(*modelCall, *recovery.Command)
	}{
		{"during the last lookup", 403, func(m *modelCall, c *recovery.Command) {
			m.expire(-8 * time.Second)
			*c = settleToolCommand(m.T, m.s, m.request(), "dispatched")
		}},
		{"saved result", 403, func(m *modelCall, _ *recovery.Command) { m.save() }},
		{"not sent", 403, func(m *modelCall, _ *recovery.Command) { m.exec(`UPDATE gateway_attempts SET state='reserved'`) }},
		{"not sent, with its state", 403, func(m *modelCall, c *recovery.Command) {
			m.exec(`UPDATE gateway_attempts SET state='reserved'`)
			*c = settleToolCommand(m.T, m.s, m.request(), "reserved")
		}},
		{"another state in the command", 403, func(m *modelCall, c *recovery.Command) { *c = settleToolCommand(m.T, m.s, m.request(), "reserved") }},
		{"repair proof", 403, func(_ *modelCall, c *recovery.Command) { c.EvidenceReference = "repair" }},
		{"stale digest", 409, func(_ *modelCall, c *recovery.Command) { c.EvidenceReference = "stale-digest" }},
		{"other agent", 409, func(_ *modelCall, c *recovery.Command) { c.EvidenceReference, c.Agent = "other-agent", "b" }},
		{"unknown target", 403, func(m *modelCall, _ *recovery.Command) { m.exec(`DELETE FROM execution_gateway_targets`) }},
		{"allowance", 400, func(_ *modelCall, c *recovery.Command) { c.Allowance = 1 }},
		{"decision ID", 400, func(_ *modelCall, c *recovery.Command) { c.ID = "decision" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, _, _ := openTool(t, 0, nil)
			m.expire(-11 * time.Second)
			command := settleToolCommand(t, m.s, m.request(), "dispatched")
			c.change(m, &command)
			recoveryHTTP(m.s).post(t, "operator", command, c.status)
			m.money(0, 5)
			var stored int
			if e := m.s.pool.QueryRow(context.Background(), `SELECT count(*) FROM recovery_commands`).Scan(&stored); e != nil || stored != 0 {
				t.Fatal("a refused command was stored", stored, e)
			}
		})
	}
	t.Run("model", func(t *testing.T) {
		m := openModelCall(t, &routerHTTP{fail: "402", noID: true}, "a", 2, nil)
		m.open()
		m.expire(-11 * time.Second)
		recoveryHTTP(m.s).post(t, "operator", settleToolCommand(t, m.s, m.request(), "dispatched"), 403)
		m.money(0, 100000)
	})
	t.Run("model with no ledger row", func(t *testing.T) {
		m := openModelCall(t, &routerHTTP{}, "a", 3, crashAt("begin"))
		m.dispatch()
		m.expire(-11 * time.Second)
		if v, e := m.s.AttemptMetadata(context.Background(), m.k, "a", "gateway", m.p.ID, 1, ""); e != nil || v[0]["next_action"] != "original_lookup_only" {
			t.Fatal(v, e)
		}
		recoveryHTTP(m.s).post(t, "operator", settleToolCommand(t, m.s, m.request(), "dispatched"), 403)
		m.money(0, 100000)
	})
}
