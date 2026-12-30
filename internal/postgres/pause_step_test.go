package postgres

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/sdk/worker"
)

const pausePatch, resumePatch = patchHead + `"pause_new_admission":true}`, patchHead + `"pause_new_admission":false}`

// sandboxAgent is the agent "a" with its own code and one event. Its step ends with the action finish.
func sandboxAgent(t *testing.T, s *Store, seconds int64, startup, delay time.Duration) (core.Scope, execution.Activation, *progressProvider) {
	t.Helper()
	ctx := context.Background()
	p := &progressProvider{t: t, startup: startup, launch: progressLauncher{started: make(chan struct{}), delay: delay}}
	cfg := progressConfig(p)
	cfg.Pool.Seconds = seconds
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, bytes.Repeat([]byte("k"), 32), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "pause"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 100}); e != nil {
		t.Fatal(e)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	return k, a, p
}

func pauseRun(t *testing.T, s *Store, k core.Scope, patch string) {
	t.Helper()
	x, e := s.Get(context.Background(), k)
	if e == nil {
		_, e = s.Accept(context.Background(), k, policyCommand("p"+string(rune('0'+x.Revision)), x.Revision, patch))
	}
	if e != nil {
		t.Fatal(e)
	}
}

// ranOnce checks that the one step of the agent ended with its decision, and that its code ran one time.
func ranOnce(t *testing.T, s *Store, k core.Scope, p *progressProvider) {
	t.Helper()
	var decisions int
	if e := s.pool.QueryRow(context.Background(), `SELECT count(*) FROM agent_decisions`).Scan(&decisions); e != nil {
		t.Fatal(e)
	}
	g, e := s.Agent(context.Background(), k, "a")
	if e != nil || g.Status != "finished" || decisions != 1 || p.creates.Load() != 1 || p.launch.calls.Load() != 1 {
		t.Fatalf("the agent is %s %q with %d decisions, %d sandboxes and %d starts of its code: %v", g.Status, g.Reason, decisions, p.creates.Load(), p.launch.calls.Load(), e)
	}
}

// Intent: a pause stops new work. It does not stop an agent that is in the middle of a step.
// Preconditions: an agent with its own code and one event. Fault: a pause at each point of the step after its admission,
// with the resume at once or after the step. Witness: the sandbox provider, the starts of the code, the decision and the agent.
// Verdict: the step goes on to its decision. There is one sandbox, and the code runs one time.
func TestPauseDuringAStepKeepsTheStep(t *testing.T) {
	for _, at := range []string{"admitted", "sandbox starts", "code runs", "result is stored"} {
		for _, short := range []bool{false, true} {
			name := at
			if short {
				name += ", then a resume"
			}
			t.Run(name, func(t *testing.T) {
				s, _ := database(t)
				ctx, stop := context.WithTimeout(context.Background(), 20*time.Second)
				defer stop()
				k, a, p := sandboxAgent(t, s, 15, 300*time.Millisecond, 300*time.Millisecond)
				n, e := s.NextInput(ctx, a)
				if e != nil {
					t.Fatal(e)
				}
				observe := func(until func(runtimewire.Progress) bool) {
					t.Helper()
					for {
						_, pr, e := s.RemoteStepProgress(ctx, a, n.Input)
						if e != nil {
							t.Fatal(e)
						}
						if until(pr) {
							return
						}
						time.Sleep(20 * time.Millisecond)
					}
				}
				switch at {
				case "admitted":
					if _, e = s.admitRuntime(ctx, n.Input, s.runtimePools["progress"]); e != nil {
						t.Fatal(e)
					}
				case "sandbox starts":
					observe(func(pr runtimewire.Progress) bool { return pr.State == runtimewire.Provisioning })
				case "code runs":
					observe(func(pr runtimewire.Progress) bool { return pr.State == runtimewire.Running })
				case "result is stored":
					observe(func(pr runtimewire.Progress) bool { return pr.State == runtimewire.Completed })
				}
				pauseRun(t, s, k, pausePatch)
				if short {
					pauseRun(t, s, k, resumePatch)
				}
				acts := execution.Activities{Store: s}
				for done := false; !done; time.Sleep(20 * time.Millisecond) {
					r, e := acts.ExecutionDecideScheduled(ctx, execution.ProgressStepInput{Activation: a, Step: execution.StepInput{Input: n.Input}})
					if e != nil {
						g, _ := s.Agent(ctx, k, "a")
						t.Fatalf("the pause ended the step, and the agent is %s %q: %v", g.Status, g.Reason, e)
					}
					done = r.Progress.State == runtimewire.Completed
				}
				if _, e = acts.ExecutionDispatchScheduled(ctx, a); e != nil {
					t.Fatal(e)
				}
				ranOnce(t, s, k, p)
			})
		}
	}
}

// pauseBeforeTheStep pauses the run after the workflow has the input of the step and before the step has a sandbox.
type pauseBeforeTheStep struct {
	*Store
	once  sync.Once
	pause func(program.Input)
}

func (s *pauseBeforeTheStep) NextInput(ctx context.Context, a execution.Activation) (execution.Next, error) {
	n, e := s.Store.NextInput(ctx, a)
	if e == nil && !n.Closed {
		s.once.Do(func() { s.pause(n.Input) })
	}
	return n, e
}

// Intent: a step that has no sandbox when the pause comes waits for the resume. The agent does not stop.
// Preconditions: a real workflow, PostgreSQL and Temporal. Fault: a pause between the input of the step and its sandbox.
// Witness: the workflow, the sandbox provider and the agent. Verdict: the workflow completes with no sandbox and no
// reservation, and the agent is held. After the resume, the step runs one time, with no retry.
func TestRealPauseBeforeAStepHoldsTheAgent(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	k, a, p := sandboxAgent(t, s, 15, 0, 0)
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{WorkerStopTimeout: time.Second})
	var input program.Input
	execution.Register(w, &execution.Activities{Store: &pauseBeforeTheStep{Store: s, pause: func(in program.Input) { input = in; pauseRun(t, s, k, pausePatch) }}})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "test", Lease: 3 * time.Second}
	if e := d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	if e := tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
		g, _ := s.Agent(ctx, k, "a")
		t.Fatalf("the agent is %s %q: %v", g.Status, g.Reason, e)
	}
	g, e := s.Agent(ctx, k, "a")
	x, _ := s.Get(ctx, k)
	if e != nil || g.Status != "held" || p.creates.Load() != 0 || x.Reserved.Micros != 0 {
		t.Fatalf("in the pause the agent is %s %q, with %d sandboxes and %d reserved: %v", g.Status, g.Reason, p.creates.Load(), x.Reserved.Micros, e)
	}
	pauseRun(t, s, k, resumePatch)
	// A worker that lost its reply asks again for the old activation. That changes nothing.
	if _, _, e = s.RemoteStepProgress(ctx, a, input); e == nil || p.creates.Load() != 0 {
		t.Fatal("the closed activation started a sandbox", p.creates.Load(), e)
	}
	if e = s.BlockActivation(ctx, a, "progression_failed"); e != nil {
		t.Fatal(e)
	}
	if e = d.Once(ctx); e != nil {
		t.Fatal(e)
	}
	a.Generation = 2
	a.Seal()
	if e = tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	ranOnce(t, s, k, p)
	var retries int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_retries`).Scan(&retries); e != nil || retries != 0 {
		t.Fatal(retries, e)
	}
}

// Intent: a pause does not take the automatic retry from an agent that an outage blocked. Fault: the run is paused when the
// retry is due. Then the run gets a resume, or a cancel. Witness: the agent and the rows of the lane.
// Verdict: in the pause the agent stays blocked, also after a retry by hand, and its row takes no pass of the lane. After the resume it gets its retry.
// After the cancel it gets none, and the lane does not read the row again.
func TestPauseDelaysTheAutomaticRetry(t *testing.T) {
	for _, end := range []string{"resume", "cancel"} {
		t.Run(end, func(t *testing.T) {
			s, k := policyFixture(t)
			ctx := context.Background()
			registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
			if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
				t.Fatal(e)
			}
			if e := s.BlockActivation(ctx, activationFor(k, "a", 1), "progression_failed"); e != nil {
				t.Fatal(e)
			}
			pauseRun(t, s, k, pausePatch)
			blockedRetryDue(t, s)
			if e := drainBlockedRetries(ctx, s); !errors.Is(e, core.ErrNotFound) {
				t.Fatal("in the pause", e)
			}
			if g, e := s.Agent(ctx, k, "a"); e != nil || g.Status != "blocked" || g.ActiveGeneration != 1 {
				t.Fatal("in the pause", g.Status, g.ActiveGeneration, e)
			}
			manual := execution.Retry{Version: 1, OperationID: "manual", IdempotencyKey: "manual", ExpectedRevision: 2, ExpectedGeneration: 1}
			if _, e := s.RetryAgent(ctx, k, "a", manual); !errors.Is(e, core.ErrDenied) {
				t.Fatal("a retry by hand in the pause", e)
			}
			status, generation := "active", uint64(2)
			if end == "resume" {
				pauseRun(t, s, k, resumePatch)
			} else {
				status, generation = "blocked", 1
				if _, e := s.Accept(ctx, k, core.Command{OperationID: "c", IdempotencyKey: "c", Kind: core.CommandCancel, ExpectedRevision: 2, Payload: []byte(`{}`)}); e != nil {
					t.Fatal(e)
				}
			}
			if e := drainBlockedRetries(ctx, s); e != nil {
				t.Fatal(e)
			}
			if g, e := s.Agent(ctx, k, "a"); e != nil || g.Status != status || g.ActiveGeneration != generation {
				t.Fatal(g.Status, g.ActiveGeneration, e)
			}
			blockedRetryDue(t, s)
			if e := drainBlockedRetries(ctx, s); !errors.Is(e, core.ErrNotFound) {
				t.Fatal("the lane reads the row again", e)
			}
		})
	}
}

// Intent: a pause does not stop a step that has a ready pod of its pool. Fault: the pause comes after the claim of the pod
// and before the request to run the code. Witness: the cluster and the progress of the step.
// Verdict: the step completes in the claimed pod, with one start of the code.
func TestPauseKeepsAStepWithAClaimedPod(t *testing.T) {
	s, f, _, k, in, _ := claimWithoutStart(t, 30, estimate)
	pauseRun(t, s, k, pausePatch)
	a, e := storedInputActivation(context.Background(), s.pool, in)
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		var p runtimewire.Progress
		if e == nil {
			_, p, e = s.RemoteStepProgress(context.Background(), a, in)
		}
		if e != nil || p.State == runtimewire.Failed || time.Now().After(end) {
			t.Fatal("the pause stopped the step", p, e)
		}
		if p.State == runtimewire.Completed {
			break
		}
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if f.Binds != 1 || f.Executes != 1 {
		t.Fatal("binds and starts", f.Binds, f.Executes)
	}
}

// Intent: a step that waits for a free place holds its agent when a pause comes, also when a place gets free in the pause.
// Fault: the only place is taken, and the pause comes. Witness: the agent and the attempts. Verdict: the agent is held with
// a new activation, and the step has no attempt.
func TestPauseHoldsAStepThatWaitsForAPlace(t *testing.T) {
	s, _ := database(t)
	ctx := slotContext(t)
	cfg := testRuntimeConfig(&runtimeProvider{})
	slotConfigure(t, ctx, s, 1, cfg)
	_, first, _ := poolStep(t, s, cfg, "first")
	_, in, k := poolStep(t, s, cfg, "second")
	if _, e := s.admitRuntime(ctx, first, cfg); e != nil {
		t.Fatal(e)
	}
	if _, e := s.admitRuntime(ctx, in, cfg); !errors.Is(e, capacity.ErrBusy) {
		t.Fatal("the step has a place", e)
	}
	pauseRun(t, s, k, pausePatch)
	if _, e := s.admitRuntime(ctx, in, cfg); !errors.Is(e, execution.ErrHeld) {
		t.Fatal("the step does not wait for the resume", e)
	}
	// The worker lost that answer and asks again. The agent gets no second new activation.
	if _, e := s.admitRuntime(ctx, in, cfg); e == nil || errors.Is(e, execution.ErrHeld) {
		t.Fatal("the closed activation was held two times", e)
	}
	var attempts, activations int
	if e := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM runtime_attempts WHERE run='second'),(SELECT count(*) FROM agent_activations WHERE run='second')`).Scan(&attempts, &activations); e != nil {
		t.Fatal(e)
	}
	if g, e := s.Agent(ctx, k, "a"); e != nil || g.Status != "held" || g.ActiveGeneration != 2 || attempts != 0 || activations != 2 {
		t.Fatal(g.Status, g.ActiveGeneration, attempts, activations, e)
	}
}

// Intent: the workflow of an activation that is over does not take the reply of the next activation.
// Fault: the pause held a step of generation 1, and its worker lost the answer of the store. The workflow of generation 1
// thus looks one more time while the call of generation 2 has a result. Witness: the action, the inbox of the recipient and
// the next input of the sender. Verdict: the late look changes nothing. Generation 2 delivers its result.
func TestAnOldActivationLeavesTheNextReply(t *testing.T) {
	ctx := context.Background()
	m, g, _ := openTool(t, 0, nil)
	m.save()
	m.dispatch()
	m.senderGoesOn()
	g.started = make(chan struct{})
	m.exec(`UPDATE agent_states SET action_policy=jsonb_set(action_policy::jsonb,'{gateway_uses}','2') WHERE agent='a'`)
	if _, e := m.s.AppendEvent(ctx, m.k, "a", execution.Submission{Version: 1, EventID: "second", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	old := m.a
	m.a.Generation = 2
	m.a.Seal()
	n, e := m.s.NextInput(ctx, m.a)
	if e != nil || n.Closed {
		t.Fatal(n, e)
	}
	m.p.ID = program.ActionID(n.Input.DecisionID, 0)
	if _, e = m.s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{m.p}}); e != nil {
		t.Fatal(e)
	}
	if p := m.dispatch(); p.State != runtimewire.Running {
		t.Fatal(p)
	}
	m.save()
	if p, e := m.s.DispatchActionProgress(ctx, old); e != nil || p.State != runtimewire.Completed {
		t.Fatal("the old activation has work", p, e)
	}
	m.dispatch()
	m.ended("delivered", "", answerEvent, answerEvent)
	m.senderGoesOn()
}
