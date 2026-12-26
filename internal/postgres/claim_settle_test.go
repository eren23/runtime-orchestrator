package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// claimEnd is the money and cleanup state of the one attempt of a run.
type claimEnd struct {
	State, Cleanup, Effect string
	Released, Scheduled    bool
	Receipt                runtimewire.Object
	Actual, Reserved, Used int64
	Passes                 int
}

func (c claimEnd) String() string {
	return fmt.Sprintf("state=%s cleanup=%s released=%v effect=%s actual=%d scheduled=%v passes=%d receipt(terminated=%v attempt=%q) run(reserved=%d used=%d)", c.State, c.Cleanup, c.Released, c.Effect, c.Actual, c.Scheduled, c.Passes, c.Receipt.Terminated, c.Receipt.Binding.Attempt, c.Reserved, c.Used)
}

func readClaimEnd(t *testing.T, s *Store, k core.Scope) claimEnd {
	t.Helper()
	ctx := context.Background()
	var c claimEnd
	var receipt []byte
	e := s.pool.QueryRow(ctx, `SELECT r.state,r.cleanup,r.released,r.cleanup_receipt,f.state,f.actual_micros,EXISTS(SELECT 1 FROM runtime_cleanup_schedule q WHERE q.org=r.org AND q.run=r.run AND q.decision=r.decision),COALESCE((SELECT q.attempts FROM runtime_cleanup_schedule q WHERE q.org=r.org AND q.run=r.run AND q.decision=r.decision),0) FROM runtime_attempts r JOIN effects f ON f.org=r.org AND f.run=r.run AND f.operation=r.attempt WHERE r.org=$1 AND r.run=$2`, k.OrganizationID, k.ExperimentID).Scan(&c.State, &c.Cleanup, &c.Released, &receipt, &c.Effect, &c.Actual, &c.Scheduled, &c.Passes)
	if e != nil {
		t.Fatal(e)
	}
	if receipt != nil && json.Unmarshal(receipt, &c.Receipt) != nil {
		t.Fatal("bad receipt", string(receipt))
	}
	x, e := s.Get(ctx, k)
	if e != nil {
		t.Fatal(e)
	}
	c.Reserved, c.Used = x.Reserved.Micros, x.Used.Micros
	return c
}

// drainClaim makes the cleanup pass of run k due and runs it, at most n times. It stops when the schedule row is
// deleted, which occurs only after a confirmed cleanup. The automatic budget is 16 passes.
func drainClaim(t *testing.T, s *Store, k core.Scope, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		poolExec(t, s, `UPDATE runtime_cleanup_schedule SET next_at=clock_timestamp() WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID)
		_ = s.DrainRuntimeCleanup(context.Background())
		if !readClaimEnd(t, s, k).Scheduled {
			return
		}
	}
}

// claimWithoutStart makes a pool with start "pool", the settlement mode and one ready pod, then admits one step.
// The admission claims the pod. The step has made no transition yet.
func claimWithoutStart(t *testing.T, provision int64, mode string) (*Store, *runtimetest.Kubernetes, runtimewire.PoolConfig, core.Scope, program.Input, func() error) {
	t.Helper()
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct = true
	cfg := poolConfig(f, "p", "pool", 1)
	cfg.Pool.ProvisionSeconds, cfg.Pool.SettlementMode = provision, mode
	slotConfigure(t, ctx, s, 4, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 1 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	a, in, k := poolStep(t, s, cfg, "run")
	if _, e := s.admitRuntime(ctx, in, cfg); e != nil || claimedPod(t, s, k, in) == "" {
		t.Fatal("claim", e)
	}
	step := func() error {
		_, pr, e := s.RemoteStepProgress(ctx, a, in)
		if e == nil && pr.State == runtimewire.Completed {
			return fmt.Errorf("the step completed after the fault")
		}
		return nil
	}
	return s, f, cfg, k, in, step
}

const estimate = "reserved_maximum_estimate"

func acceptCommand(t *testing.T, s *Store, k core.Scope, kind core.CommandKind, payload string) {
	t.Helper()
	if _, e := s.Accept(context.Background(), k, core.Command{OperationID: string(kind), IdempotencyKey: string(kind), Kind: kind, ExpectedRevision: 1, Payload: []byte(payload)}); e != nil {
		t.Fatal(kind, e)
	}
}

// checkClaimLiable checks that the step made no transition and that the full maximum stays reserved.
func checkClaimLiable(t *testing.T, s *Store, f *runtimetest.Kubernetes, k core.Scope, cfg runtimewire.PoolConfig) {
	t.Helper()
	f.Mu.Lock()
	binds, executes := f.Binds, f.Executes
	f.Mu.Unlock()
	c := readClaimEnd(t, s, k)
	if c.State != "intent" || c.Effect != "reserved" || c.Reserved != cfg.Pool.Maximum.Micros || c.Used != 0 || binds != 0 || executes != 0 {
		t.Fatal("precondition: the claimed step must make no transition", c, "binds", binds, "executes", executes)
	}
}

// checkClaimSettled is the verdict: the claimed pod is gone, the cleanup is confirmed on an exact termination receipt
// of the attempt, and the effect is settled at the pool maximum with nothing reserved.
func checkClaimSettled(t *testing.T, s *Store, f *runtimetest.Kubernetes, k core.Scope, cfg runtimewire.PoolConfig, in program.Input) {
	t.Helper()
	r, e := s.readAttempt(context.Background(), k, in.AgentID, in.DecisionID)
	if e != nil {
		t.Fatal(e)
	}
	c := readClaimEnd(t, s, k)
	m := cfg.Pool.Maximum.Micros
	if objectCount(f) != 0 || c.Cleanup != "confirmed" || !c.Released || !c.Receipt.Terminated || c.Receipt.Binding.Attempt != r.Attempt || c.Effect != "succeeded" || c.Actual != m || c.Reserved != 0 || c.Used != m || c.Scheduled {
		t.Errorf("claimed step did not settle: %v objects=%d", c, objectCount(f))
	}
}

// Intent: a step that claims a pool pod in its admission and never makes its first transition still settles.
// Preconditions: a pool with start "pool" and one ready pod. The admission of the step claims the pod and commits.
// Fault: right after the claim, a cancel, a pause, a policy change of the agent, or the end of the provision time.
// Action: the step tries to progress one time, then the cleanup passes run (the test makes each pass due at once).
// Witness: the objects of the cluster fixture, the attempt row, the effect row and the run ledger.
// Invariant: until the cleanup has a termination receipt of the claimed pod, the full maximum stays reserved.
// Deadline: the 16 automatic cleanup passes. Cleanup: each subtest has its own schema and fixture.
// Verdict: no object stays, the cleanup is confirmed on a receipt that names the attempt, the effect is succeeded
// at the pool maximum, and nothing stays reserved.
func TestPoolClaimedStepThatNeverStartsSettles(t *testing.T) {
	for _, c := range []struct {
		name      string
		provision int64
		fault     func(*testing.T, *Store, core.Scope)
	}{
		{"cancel", 60, func(t *testing.T, s *Store, k core.Scope) { acceptCommand(t, s, k, core.CommandCancel, `{}`) }},
		{"pause", 60, func(t *testing.T, s *Store, k core.Scope) {
			acceptCommand(t, s, k, core.CommandUpdate, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)
		}},
		{"policy", 60, func(t *testing.T, s *Store, k core.Scope) {
			acceptCommand(t, s, k, core.CommandUpdate, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","gateway_uses":1}}`)
		}},
		// The worker stops after the claim. Its retry comes after the provision deadline (1 s here).
		{"deadline", 1, func(*testing.T, *Store, core.Scope) { time.Sleep(1100 * time.Millisecond) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, f, cfg, k, in, step := claimWithoutStart(t, c.provision, estimate)
			c.fault(t, s, k)
			if e := step(); e != nil {
				t.Fatal(e)
			}
			checkClaimLiable(t, s, f, k, cfg)
			drainClaim(t, s, k, 16)
			checkClaimSettled(t, s, f, k, cfg, in)
		})
	}
}

// Intent: the cancel alone is not termination evidence. Fault: a cancel after the claim, then each delete of the
// cluster gets an ambiguous 503. Witness: the ledger during the outage, then after it. Verdict: during the outage
// the effect is not settled and the full maximum stays reserved. After the outage the step settles at the maximum.
func TestPoolClaimedStepStaysLiableUntilTermination(t *testing.T) {
	s, f, cfg, k, in, step := claimWithoutStart(t, 60, estimate)
	acceptCommand(t, s, k, core.CommandCancel, `{}`)
	if e := step(); e != nil {
		t.Fatal(e)
	}
	checkClaimLiable(t, s, f, k, cfg)
	f.Mu.Lock()
	f.AmbiguousStop = true
	f.Mu.Unlock()
	drainClaim(t, s, k, 4)
	if c := readClaimEnd(t, s, k); c.Effect == "succeeded" || c.Cleanup == "confirmed" || c.Reserved != cfg.Pool.Maximum.Micros || c.Used != 0 || objectCount(f) == 0 {
		t.Fatal("settled with no termination evidence", c, "objects", objectCount(f))
	}
	f.Mu.Lock()
	f.AmbiguousStop = false
	f.Mu.Unlock()
	drainClaim(t, s, k, 12)
	checkClaimSettled(t, s, f, k, cfg, in)
}

// Intent: the operator runtime_settle can end a claimed step that never started, from the termination receipt of
// its cleanup. Fault: a cancel after the claim, then an SQL fault blocks each settlement after the receipt is
// written. Action: the operator sends runtime_settle with the digest of that receipt. Witness: the HTTP status and
// the run ledger. Verdict: 202, and the maximum moves from reserved to used.
func TestPoolClaimedStepOperatorSettle(t *testing.T) {
	s, f, cfg, k, in, step := claimWithoutStart(t, 60, estimate)
	ctx := context.Background()
	acceptCommand(t, s, k, core.CommandCancel, `{}`)
	if e := step(); e != nil {
		t.Fatal(e)
	}
	checkClaimLiable(t, s, f, k, cfg)
	poolExec(t, s, `ALTER TABLE effects ADD CONSTRAINT block_settlement CHECK(state <> 'succeeded')`)
	for i := 0; i < 6 && readClaimEnd(t, s, k).Receipt.Binding.Attempt == ""; i++ {
		drainClaim(t, s, k, 1)
	}
	poolExec(t, s, `ALTER TABLE effects DROP CONSTRAINT block_settlement`)
	r, e := s.readAttempt(ctx, k, in.AgentID, in.DecisionID)
	if e != nil {
		t.Fatal(e)
	}
	var receipt []byte
	if e = s.pool.QueryRow(ctx, `SELECT cleanup_receipt FROM runtime_attempts WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&receipt); e != nil || receipt == nil {
		t.Fatal("no receipt", readClaimEnd(t, s, k), e)
	}
	proof := recoveryProof("claim-receipt", "adapter_result", k, r.Attempt, r.State, program.Digest(receipt))
	proof.Agent = "a"
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e = s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	recoveryHTTP(s).post(t, "operator", recovery.Command{OperationID: "settle", IdempotencyKey: "settle", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "runtime_settle", Reason: "settle the claimed step from its termination receipt", EvidenceReference: proof.Reference, Scope: k, Agent: "a", ID: in.DecisionID, Attempt: r.Attempt, ExpectedState: r.State}, 202)
	if c := readClaimEnd(t, s, k); c.Cleanup != "confirmed" || c.Effect != "succeeded" || c.Actual != cfg.Pool.Maximum.Micros || c.Reserved != 0 || c.Used != cfg.Pool.Maximum.Micros || objectCount(f) != 0 {
		t.Error("operator settle", c, "objects", objectCount(f))
	}
}

// Intent: with no settlement mode, a terminated step has no final receipt, so nothing settles it.
// Preconditions: a pool with settlement_mode "" (the store accepts it). Fault: a fresh step that runs to its result,
// or a claimed step that a cancel stops before its first transition. Action: 16 cleanup passes.
// Witness: the receipt (terminated, with no bill and no estimate), the effect row and the run ledger.
// Invariant: a receipt that is not final never moves or settles the effect. Verdict: no settlement, actual 0,
// the full maximum reserved, used 0. A settlement at zero here is a money fault.
func TestRuntimeWithNoSettlementModeStaysReserved(t *testing.T) {
	check := func(t *testing.T, s *Store, k core.Scope, cfg runtimewire.PoolConfig, effect string) {
		t.Helper()
		drainClaim(t, s, k, 16)
		c := readClaimEnd(t, s, k)
		if !c.Receipt.Terminated || c.Receipt.BillingFinal || c.Receipt.SettlementKind != "" {
			t.Fatal("precondition: the cleanup must give a terminated receipt with no bill and no estimate", c)
		}
		if c.Effect != effect || c.Cleanup == "confirmed" || c.Actual != 0 || c.Reserved != cfg.Pool.Maximum.Micros || c.Used != 0 {
			t.Errorf("settled with no final receipt: %v", c)
		}
	}
	t.Run("fresh", func(t *testing.T) {
		s, _ := database(t)
		ctx := context.Background()
		f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
		cfg := poolConfig(f, "p", "", 0)
		cfg.Pool.SettlementMode = ""
		slotConfigure(t, ctx, s, 4, cfg)
		a, in, k := poolStep(t, s, cfg, "run")
		if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
			t.Fatal(pr, e)
		}
		check(t, s, k, cfg, "dispatched")
	})
	t.Run("claimed", func(t *testing.T) {
		s, f, cfg, k, _, step := claimWithoutStart(t, 60, "")
		acceptCommand(t, s, k, core.CommandCancel, `{}`)
		if e := step(); e != nil {
			t.Fatal(e)
		}
		checkClaimLiable(t, s, f, k, cfg)
		check(t, s, k, cfg, "reserved")
	})
}

// Intent: a cancel makes the cleanup of a claimed step that never started due at once, as for a step in creating.
// Preconditions: a claimed step in state intent. Its first pass is at the step deadline + 30 s.
// Fault: a cancel. Action: the cleanup passes run on their own schedule (the test does not move next_at).
// Witness: next_at of the schedule row, the cluster objects and the run ledger. Deadline: 20 s, far less than the
// step deadline. Verdict: next_at is due at the cancel, and the step settles at the maximum before the deadline.
func TestPoolCancelMakesClaimedCleanupDue(t *testing.T) {
	s, f, cfg, k, in, step := claimWithoutStart(t, 60, estimate)
	ctx := context.Background()
	due := func() bool {
		var due bool
		if e := s.pool.QueryRow(ctx, `SELECT next_at<=clock_timestamp() FROM runtime_cleanup_schedule WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&due); e != nil {
			t.Fatal(e)
		}
		return due
	}
	if due() {
		t.Fatal("precondition: the first pass must wait for the step deadline")
	}
	acceptCommand(t, s, k, core.CommandCancel, `{}`)
	if !due() {
		t.Fatal("the cancel did not make the cleanup of the claimed step due")
	}
	if e := step(); e != nil {
		t.Fatal(e)
	}
	for end := time.Now().Add(20 * time.Second); readClaimEnd(t, s, k).Scheduled && time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
		_ = s.DrainRuntimeCleanup(ctx)
	}
	checkClaimSettled(t, s, f, k, cfg, in)
}

// Intent: the warm case of the claim that never starts. A step that claims the warm pod of its agent and never makes
// its first transition settles, and so does the step that gave it the pod. Preconditions: a pool with start "warm".
// Step 1 of agent a completed and kept its pod. The admission of step 2 claims the pod and commits.
// Fault: right after the claim, a cancel, a pause, a policy change of the agent, or the end of the provision time.
// Action: step 2 tries to progress one time. Then the cleanup passes of step 2 run (the test makes each pass due at
// once), and the confirmation of step 2 makes the pass of step 1 due. Witness: the cluster fixture, the attempt rows,
// the effect rows and the run ledger. Invariant: no step settles before the final termination receipt of the pod.
// Step 2 sends no Bind and no Execute before its cleanup. Deadline: 16 passes of step 2, 4 passes of step 1.
// Verdict: no object stays. Each step is confirmed on a receipt that names its own attempt and the one container of
// the pod. Each effect is succeeded at the pool maximum, and nothing stays reserved.
func TestWarmClaimedStepThatNeverStartsSettles(t *testing.T) {
	for _, c := range []struct {
		name      string
		provision int64
		fault     func(*testing.T, *Store, core.Scope)
	}{
		{"cancel", 60, func(t *testing.T, s *Store, k core.Scope) { acceptCommand(t, s, k, core.CommandCancel, `{}`) }},
		{"pause", 60, func(t *testing.T, s *Store, k core.Scope) {
			acceptCommand(t, s, k, core.CommandUpdate, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)
		}},
		{"policy", 60, func(t *testing.T, s *Store, k core.Scope) {
			acceptCommand(t, s, k, core.CommandUpdate, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","gateway_uses":1}}`)
		}},
		{"deadline", 1, func(*testing.T, *Store, core.Scope) { time.Sleep(1100 * time.Millisecond) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			f := runtimetest.NewKubernetes(t, warmLauncher())
			f.Distinct = true
			cfg := poolConfig(f, "p", "warm", 1)
			cfg.Pool.ProvisionSeconds = c.provision
			slotConfigure(t, ctx, s, 4, cfg)
			if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 1 {
				t.Fatal("refill", poolRows(t, s), e)
			}
			k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
			a := warmAgents(t, s, cfg, k, 2, "a")["a"]
			warmRunStep(t, s, a, warmInput(t, s, a))
			in := warmInput(t, s, a)
			if _, e := s.admitRuntime(ctx, in, cfg); e != nil {
				t.Fatal("claim", e)
			}
			requests := func() int { f.Mu.Lock(); defer f.Mu.Unlock(); return f.Binds + f.Executes }
			before := requests()
			c.fault(t, s, k)
			if _, pr, e := s.RemoteStepProgress(ctx, a, in); e == nil && pr.State == runtimewire.Completed {
				t.Fatal("the step completed after the fault")
			}
			effect := func(attempt string) (string, int64) {
				t.Helper()
				var state string
				var actual int64
				if e := s.pool.QueryRow(ctx, `SELECT state,actual_micros FROM effects WHERE org=$1 AND run=$2 AND operation=$3`, k.OrganizationID, k.ExperimentID, attempt).Scan(&state, &actual); e != nil {
					t.Fatal(e)
				}
				return state, actual
			}
			steps := warmAttempts(t, s, k, "a")
			liable := func(when string) {
				t.Helper()
				x, _ := s.Get(ctx, k)
				one, _ := effect(steps[0].attempt)
				two, _ := effect(steps[1].attempt)
				if one == "succeeded" || two == "succeeded" || x.Reserved.Micros != 2*cfg.Pool.Maximum.Micros || x.Used.Micros != 0 {
					t.Fatal("settled before the final receipt", when, one, two, x)
				}
			}
			r, e := s.readAttempt(ctx, k, "a", in.DecisionID)
			if two, _ := effect(steps[1].attempt); e != nil || len(steps) != 2 || steps[1].pod != steps[0].pod || !steps[0].released || r.State != "intent" || two != "reserved" || requests() != before {
				t.Fatal("precondition: a claimed step with no transition", steps, r.State, two, requests()-before, e)
			}
			liable("before the cleanup")
			// A fence or a block ends the claimed pod at once, as for an attempt in creating.
			if c.name == "cancel" {
				var due bool
				if e := s.pool.QueryRow(ctx, `SELECT next_at<=clock_timestamp() FROM runtime_cleanup_schedule WHERE decision=$1`, in.DecisionID).Scan(&due); e != nil || !due {
					t.Fatal("the cancel did not make the cleanup of the claimed step due", due, e)
				}
			}
			for i := 0; i < 16 && warmAttempts(t, s, k, "a")[1].cleanup != "confirmed"; i++ {
				poolExec(t, s, `UPDATE runtime_cleanup_schedule SET next_at=clock_timestamp() WHERE decision=$1`, in.DecisionID)
				_ = s.DrainRuntimeCleanup(ctx)
				if warmAttempts(t, s, k, "a")[1].cleanup != "confirmed" {
					liable(fmt.Sprint("after pass ", i))
				}
			}
			// The confirmation of step 2 makes the pass of step 1 due.
			for i := 0; i < 4 && warmAttempts(t, s, k, "a")[0].cleanup != "confirmed"; i++ {
				_ = s.DrainRuntimeCleanup(ctx)
			}
			steps = warmAttempts(t, s, k, "a")
			for i, st := range steps {
				state, actual := effect(st.attempt)
				if st.cleanup != "confirmed" || !st.released || !st.receipt.Terminated || st.receipt.Binding.Attempt != st.attempt || st.receipt.ExecutionIdentity != steps[1].receipt.ExecutionIdentity || state != "succeeded" || actual != cfg.Pool.Maximum.Micros {
					t.Error("step", i+1, "did not settle: cleanup", st.cleanup, "released", st.released, "terminated", st.receipt.Terminated, "own receipt", st.receipt.Binding.Attempt == st.attempt, "effect", state, actual)
				}
			}
			x, _ := s.Get(ctx, k)
			if x.Reserved.Micros != 0 || x.Used.Micros != 2*cfg.Pool.Maximum.Micros || objectCount(f) != 0 || len(warmTokens(t, s)) != 0 {
				t.Error("end", x, objectCount(f), warmTokens(t, s))
			}
		})
	}
}
