package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
	"time"
)

// warmLauncher gives an output with no action, so a step of one agent needs no other agent.
func warmLauncher() *runtimeLauncher {
	return &runtimeLauncher{output: runtimewire.OutputBytes(program.Output{Version: 2, State: json.RawMessage(`{}`)})}
}

// warmAgents makes the run k with one OCI agent for each id on the pool of cfg. Each agent has n events.
func warmAgents(t *testing.T, s *Store, cfg runtimewire.PoolConfig, k core.Scope, n int, ids ...string) map[string]execution.Activation {
	t.Helper()
	ctx := context.Background()
	if _, e := s.Create(ctx, k, core.Budget{Micros: 1000}); e != nil {
		t.Fatal(e)
	}
	st, e := s.IngestInput(ctx, k, "operator", inputRequest("upload", []byte("input")))
	if e != nil {
		t.Fatal(e)
	}
	out := map[string]execution.Activation{}
	for _, id := range ids {
		out[id] = registerProgress(t, s, k, id, program.Script{Version: "oci-step/v2", InputManifest: inputManifest(st.Ref), OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: "r1", ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
		if _, e := s.GrantArtifactRead(ctx, k, "operator", execution.ReadGrant{Version: 1, OperationID: "grant-" + id, IdempotencyKey: "grant-" + id, ExpectedRevision: 1, AgentID: id, Ref: st.Ref, Allow: true}); e != nil {
			t.Fatal(e)
		}
		for i := 0; i < n; i++ {
			if _, e := s.AppendEvent(ctx, k, id, execution.Submission{Version: 1, EventID: fmt.Sprint("e", i), ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)}); e != nil {
				t.Fatal(e)
			}
		}
	}
	return out
}

// warmInput gives the input of the next step of the agent of a.
func warmInput(t *testing.T, s *Store, a execution.Activation) program.Input {
	t.Helper()
	n, e := s.NextInput(context.Background(), a)
	if e != nil || n.Closed {
		t.Fatal("next input", n.Closed, e)
	}
	return n.Input
}

// warmRunStep runs one step to its result and commits its decision.
func warmRunStep(t *testing.T, s *Store, a execution.Activation, in program.Input) {
	t.Helper()
	ctx := context.Background()
	out, pr, e := runtimeStepToEnd(ctx, s, a, in)
	if e != nil || pr.State != runtimewire.Completed {
		t.Fatal("step", pr, e)
	}
	if _, e = s.RecordDecision(ctx, in, out); e != nil {
		t.Fatal(e)
	}
}

type warmAttempt struct {
	decision, attempt, pod, cleanup string
	released                        bool
	receipt                         runtimewire.Object
}

// warmAttempts gives the attempts of the agent in the order of their steps.
func warmAttempts(t *testing.T, s *Store, k core.Scope, agent string) []warmAttempt {
	t.Helper()
	rows, e := s.pool.Query(context.Background(), `SELECT decision,attempt,COALESCE(convert_from(placement,'UTF8')::jsonb->>'Pod',''),cleanup,released,cleanup_receipt FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 ORDER BY cursor`, k.OrganizationID, k.ExperimentID, agent)
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	var out []warmAttempt
	for rows.Next() {
		var a warmAttempt
		var receipt []byte
		if e = rows.Scan(&a.decision, &a.attempt, &a.pod, &a.cleanup, &a.released, &receipt); e != nil {
			t.Fatal(e)
		}
		if receipt != nil {
			json.Unmarshal(receipt, &a.receipt)
		}
		out = append(out, a)
	}
	return out
}

func warmTokens(t *testing.T, s *Store) map[string]string {
	t.Helper()
	rows, e := s.pool.Query(context.Background(), `SELECT run||'/'||agent,decision FROM warm_pods`)
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var owner, decision string
		rows.Scan(&owner, &decision)
		out[owner] = decision
	}
	return out
}

func sandboxCount(f *runtimetest.Kubernetes) int {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	n := 0
	for key := range f.Objects {
		if strings.HasPrefix(key, "sandboxes/") {
			n++
		}
	}
	return n
}

// drainCleanup runs the cleanup lane until each attempt of the run is confirmed, for at most 20 s.
func drainCleanup(t *testing.T, s *Store, k core.Scope) {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		var open int
		if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE org=$1 AND run=$2 AND cleanup<>'confirmed'`, k.OrganizationID, k.ExperimentID).Scan(&open); e != nil {
			t.Fatal(e)
		}
		if open == 0 {
			return
		}
		if e := s.DrainRuntimeCleanup(ctx); errors.Is(e, core.ErrNotFound) {
			time.Sleep(100 * time.Millisecond)
		}
	}
	t.Fatal("cleanup did not end", warmAttempts(t, s, k, "a"))
}

func cancelRun(t *testing.T, s *Store, k core.Scope) {
	t.Helper()
	ctx := context.Background()
	x, e := s.Get(ctx, k)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandCancel, ExpectedRevision: x.Revision}); e != nil {
		t.Fatal(e)
	}
}

// Intent: one agent keeps one pod for its steps in a run. Preconditions: a pool with start "warm" and one ready pod.
// Action: three steps of agent a, then a cleanup pass of the first step while the pod lives, then a cancel.
// Witness: the cluster fixture (creates, Bind, Sandbox objects), the launcher count and the ledger.
// Invariants: each step binds the same pod and starts its program one time. The agent holds one slot. A step that
// gave its pod to the next step is not confirmed and keeps its reservation until the pod ends.
// Deadline: 20 s for the cleanup. Cleanup: the cancel ends the pod at once. Verdict: each step is confirmed with the
// termination of the same container, the maximum is settled three times, nothing stays reserved and no object stays.
func TestWarmAgentKeepsOnePodForItsSteps(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	launch := warmLauncher()
	f := runtimetest.NewKubernetes(t, launch)
	f.Distinct = true
	cfg := poolConfig(f, "p", "warm", 1)
	slotConfigure(t, ctx, s, 4, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 1 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	a := warmAgents(t, s, cfg, k, 3, "a")["a"]
	for i := 0; i < 3; i++ {
		warmRunStep(t, s, a, warmInput(t, s, a))
		steps := warmAttempts(t, s, k, "a")
		if tokens := warmTokens(t, s); tokens["run/a"] != steps[i].decision {
			t.Fatal("no warm token after step", i, tokens)
		}
	}
	steps := warmAttempts(t, s, k, "a")
	f.Mu.Lock()
	creates, binds, executes := f.Creates, f.Binds, f.Executes
	f.Mu.Unlock()
	if len(steps) != 3 || steps[0].pod == "" || steps[1].pod != steps[0].pod || steps[2].pod != steps[0].pod || creates != 2 || binds != 3 || executes != 3 || launch.calls != 3 || sandboxCount(f) != 1 {
		t.Fatal("one pod for the steps", steps, creates, binds, executes, launch.calls, sandboxCount(f))
	}
	var held int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE NOT released`).Scan(&held); e != nil || held != 1 || !steps[0].released || !steps[1].released || steps[2].released {
		t.Fatal("slots", held, steps, e)
	}
	// A handed step waits for the end of the pod: no confirmation, no settlement and no request to the cluster.
	before := clusterWrites(f)
	if e := s.ReconcileRuntimeCleanup(ctx, k, "a", steps[0].decision); e == nil {
		t.Fatal("a handed step was confirmed while its pod lives")
	}
	x, _ := s.Get(ctx, k)
	if clusterWrites(f) != before || warmAttempts(t, s, k, "a")[0].cleanup == "confirmed" || x.Reserved.Micros != 30 || x.Used.Micros != 0 {
		t.Fatal("a handed step ended early", clusterWrites(f)-before, x)
	}
	var due bool
	if e := s.pool.QueryRow(ctx, `SELECT next_at<=clock_timestamp()+interval '60 seconds' FROM runtime_cleanup_schedule WHERE decision=$1`, steps[2].decision).Scan(&due); e != nil || due {
		t.Fatal("the holder cleanup is due during its warm window", due, e)
	}
	cancelRun(t, s, k)
	if e := s.pool.QueryRow(ctx, `SELECT next_at<=clock_timestamp() FROM runtime_cleanup_schedule WHERE decision=$1`, steps[2].decision).Scan(&due); e != nil || !due {
		t.Fatal("the cancel did not end the warm window", due, e)
	}
	drainCleanup(t, s, k)
	steps = warmAttempts(t, s, k, "a")
	x, _ = s.Get(ctx, k)
	for i, st := range steps {
		if !st.released || !st.receipt.Terminated || !st.receipt.CleanupComplete || st.receipt.Binding.Attempt != st.attempt || st.receipt.ExecutionIdentity != steps[2].receipt.ExecutionIdentity || st.receipt.Binding.PhysicalUID != steps[2].receipt.Binding.PhysicalUID || !f.Provider.ExactTermination(placementOf(t, s, k, st.decision), st.receipt) {
			t.Fatal("termination evidence of step", i, st)
		}
	}
	if x.Reserved.Micros != 0 || x.Used.Micros != 30 || objectCount(f) != 0 || len(warmTokens(t, s)) != 0 {
		t.Fatal("end", x, objectCount(f), warmTokens(t, s))
	}
}

func placementOf(t *testing.T, s *Store, k core.Scope, decision string) runtimewire.Placement {
	t.Helper()
	r, e := s.readAttempt(context.Background(), k, "a", decision)
	if e != nil {
		t.Fatal(e)
	}
	var p runtimewire.Placement
	json.Unmarshal(r.Placement, &p)
	return p
}

// Intent: a warm pod never moves to another agent or another run. Preconditions: three ready pods. Action: a step of
// agent a and agent b of one run and of agent a of another run, then the next step of each. Witness: the pods of the
// attempts and the tokens. Verdict: each agent keeps its own pod, and no pod serves two owners.
func TestWarmPodNeverCrossesAgentsOrRuns(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, warmLauncher())
	f.Distinct = true
	cfg := poolConfig(f, "p", "warm", 3)
	slotConfigure(t, ctx, s, 8, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 3 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	one := core.Scope{OrganizationID: "org", ExperimentID: "one"}
	two := core.Scope{OrganizationID: "org", ExperimentID: "two"}
	agents := warmAgents(t, s, cfg, one, 2, "a", "b")
	other := warmAgents(t, s, cfg, two, 2, "a")["a"]
	for round := 0; round < 2; round++ {
		for _, a := range []execution.Activation{agents["a"], agents["b"], other} {
			warmRunStep(t, s, a, warmInput(t, s, a))
		}
	}
	pods := map[string]string{}
	for _, owner := range []struct {
		k     core.Scope
		agent string
	}{{one, "a"}, {one, "b"}, {two, "a"}} {
		steps := warmAttempts(t, s, owner.k, owner.agent)
		if len(steps) != 2 || steps[0].pod == "" || steps[1].pod != steps[0].pod {
			t.Fatal("an agent lost its pod", owner, steps)
		}
		if prior, used := pods[steps[0].pod]; used {
			t.Fatal("one pod served two owners", prior, owner)
		}
		pods[steps[0].pod] = owner.k.ExperimentID + "/" + owner.agent
	}
	if tokens := warmTokens(t, s); len(tokens) != 3 {
		t.Fatal("tokens", tokens)
	}
	// A token of another pool of the agent: the next step takes a pool pod, and the holder keeps its pod and slot.
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] < 2 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	three := core.Scope{OrganizationID: "org", ExperimentID: "three"}
	a := warmAgents(t, s, cfg, three, 2, "a")["a"]
	warmRunStep(t, s, a, warmInput(t, s, a))
	poolExec(t, s, `UPDATE warm_pods SET pool='other' WHERE run='three'`)
	warmRunStep(t, s, a, warmInput(t, s, a))
	if steps := warmAttempts(t, s, three, "a"); steps[0].pod == "" || steps[1].pod == "" || steps[1].pod == steps[0].pod || steps[0].released {
		t.Fatal("a step took the pod of a token of another pool", steps)
	}
}

// Intent: a warm pod ends when its idle limit passes, when a step does not complete and when the pod has too little
// life left for a step. Witness: the tokens, the cleanup schedule, the pods of the attempts and the cluster objects.
// Verdict: no claim of an expired pod, no token after a failed program or for a short pod life, and each such pod is
// cleaned up with confirmed termination.
func TestWarmIdleLimitAndFailureEndThePod(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	launch := warmLauncher()
	f := runtimetest.NewKubernetes(t, launch)
	f.Distinct = true
	cfg := poolConfig(f, "p", "warm", 1)
	slotConfigure(t, ctx, s, 8, cfg)
	refill := func() {
		t.Helper()
		if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 1 {
			t.Fatal("refill", poolRows(t, s), e)
		}
	}
	due := func(decision string) bool {
		t.Helper()
		var due bool
		if e := s.pool.QueryRow(ctx, `SELECT next_at<=clock_timestamp() FROM runtime_cleanup_schedule WHERE decision=$1`, decision).Scan(&due); e != nil {
			t.Fatal(e)
		}
		return due
	}
	// The idle limit: the token of step one expired. Step two does not take the pod.
	refill()
	idle := core.Scope{OrganizationID: "org", ExperimentID: "idle"}
	a := warmAgents(t, s, cfg, idle, 2, "a")["a"]
	warmRunStep(t, s, a, warmInput(t, s, a))
	refill()
	poolExec(t, s, `UPDATE warm_pods SET until=clock_timestamp()-interval '1 second'`)
	warmRunStep(t, s, a, warmInput(t, s, a))
	steps := warmAttempts(t, s, idle, "a")
	if steps[1].pod == "" || steps[1].pod == steps[0].pod || steps[0].released {
		t.Fatal("an expired warm pod was claimed", steps)
	}
	cancelRun(t, s, idle)
	drainCleanup(t, s, idle)
	// A program that does not complete, and a completed program with an output that the kernel refuses, give no token.
	// Their cleanup is due at once.
	var in program.Input
	for i, output := range []string{"not json", "[1,2]"} {
		refill()
		failed := core.Scope{OrganizationID: "org", ExperimentID: fmt.Sprint("failed", i)}
		a = warmAgents(t, s, cfg, failed, 1, "a")["a"]
		launch.output = []byte(output)
		in = warmInput(t, s, a)
		if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e == nil && pr.State == runtimewire.Completed {
			t.Fatal("an invalid result completed", output)
		}
		if tokens := warmTokens(t, s); len(tokens) != 0 || !due(in.DecisionID) {
			t.Fatal("a failed program kept its pod", output, tokens)
		}
		launch.output = warmLauncher().output
		cancelRun(t, s, failed)
		drainCleanup(t, s, failed)
	}
	// A pod with less life left than the exposure of a step gives no token.
	refill()
	var id string
	var raw []byte
	if e := s.pool.QueryRow(ctx, `SELECT id,placement FROM pool_pods`).Scan(&id, &raw); e != nil {
		t.Fatal(e)
	}
	var pp runtimewire.Placement
	json.Unmarshal(raw, &pp)
	pp.Deadline = time.Now().Add(time.Duration(cfg.Pool.ExposureSeconds()-5) * time.Second)
	raw, _ = json.Marshal(pp)
	poolExec(t, s, `UPDATE pool_pods SET placement=$2 WHERE id=$1`, id, raw)
	short := core.Scope{OrganizationID: "org", ExperimentID: "short"}
	a = warmAgents(t, s, cfg, short, 1, "a")["a"]
	in = warmInput(t, s, a)
	warmRunStep(t, s, a, in)
	if tokens := warmTokens(t, s); len(tokens) != 0 || !due(in.DecisionID) || warmAttempts(t, s, short, "a")[0].pod != id {
		t.Fatal("a pod near its end stayed warm", tokens)
	}
	cancelRun(t, s, short)
	drainCleanup(t, s, short)
	if n := sandboxCount(f); n != 0 {
		t.Fatal("pods stayed", n)
	}
	// An orphan token past its idle limit goes away with the next pass of the pool lane.
	poolExec(t, s, `INSERT INTO warm_pods(org,run,agent,pool,pod,decision,until) VALUES('org','gone','a','p','x','d',clock_timestamp()-interval '1 second')`)
	if _, e := s.DrainPool(ctx, false); e != nil || len(warmTokens(t, s)) != 0 {
		t.Fatal("an orphan token stayed", warmTokens(t, s), e)
	}
}

// Intent: a crash between the claim of a warm pod and its Bind does not lose the pod or run a program two times.
// Faults: the process ends after the claim commits, then the reply of the Bind is lost. Each read runs on a new store.
// Witness: the runner counts and the launcher. Verdict: the second step runs one time on the pod of the first step.
func TestWarmCrashBetweenClaimAndBind(t *testing.T) {
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	launch := warmLauncher()
	f := runtimetest.NewKubernetes(t, launch)
	f.Distinct = true
	cfg := poolConfig(f, "p", "warm", 1)
	slotConfigure(t, ctx, s, 4, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	a := warmAgents(t, s, cfg, k, 2, "a")["a"]
	warmRunStep(t, s, a, warmInput(t, s, a))
	in := warmInput(t, s, a)
	if _, e := s.admitRuntime(ctx, in, cfg); e != nil {
		t.Fatal("claim", e)
	}
	steps := warmAttempts(t, s, k, "a")
	if len(steps) != 2 || steps[1].pod != steps[0].pod || !steps[0].released {
		t.Fatal("claim", steps)
	}
	restart := func() *Store {
		r, e := Open(ctx, dsn)
		if e != nil {
			t.Fatal(e)
		}
		bindFixtureRecovery(t, r)
		t.Cleanup(r.Close)
		if e = r.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
			t.Fatal(e)
		}
		return r
	}
	f.Mu.Lock()
	f.LoseBind = true
	f.Mu.Unlock()
	if _, pr, e := restart().RemoteStepProgress(ctx, a, in); e != nil || pr.State == runtimewire.Completed {
		t.Fatal("lost Bind reply", pr, e)
	}
	warmRunStep(t, restart(), a, in)
	f.Mu.Lock()
	binds, executes := f.Binds, f.Executes
	f.Mu.Unlock()
	if binds != 3 || executes != 2 || launch.calls != 2 || sandboxCount(f) != 1 {
		t.Fatal("crash", binds, executes, launch.calls, sandboxCount(f))
	}
}

// Intent: a handed step is confirmed only with the exact termination of its own pod. Preconditions: two steps of agent
// a on one warm pod, a cancel and the confirmed cleanup of step two, the last attempt of the pod. Faults: the receipt of
// step two names another incarnation, another runner boot, or has no termination observation. Witness: the cleanup of
// step one and the settlement of the run. Invariant: no confirmation and no settlement of step one with a wrong
// receipt. Verdict: with the true receipt, step one is confirmed, the maximum is settled two times and nothing stays
// reserved.
func TestWarmHandedStepNeedsTheExactPodEnd(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, warmLauncher())
	f.Distinct = true
	cfg := poolConfig(f, "p", "warm", 1)
	slotConfigure(t, ctx, s, 4, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	a := warmAgents(t, s, cfg, k, 2, "a")["a"]
	for i := 0; i < 2; i++ {
		warmRunStep(t, s, a, warmInput(t, s, a))
	}
	steps := warmAttempts(t, s, k, "a")
	cancelRun(t, s, k)
	deadline := time.Now().Add(20 * time.Second)
	for s.ReconcileRuntimeCleanup(ctx, k, "a", steps[1].decision) != nil {
		if time.Now().After(deadline) {
			t.Fatal("the pod did not end")
		}
		time.Sleep(100 * time.Millisecond)
	}
	var raw []byte
	if e := s.pool.QueryRow(ctx, `SELECT cleanup_receipt FROM runtime_attempts WHERE decision=$1`, steps[1].decision).Scan(&raw); e != nil {
		t.Fatal(e)
	}
	receipt := func(change func(*runtimewire.Object)) {
		t.Helper()
		var o runtimewire.Object
		if e := json.Unmarshal(raw, &o); e != nil {
			t.Fatal(e)
		}
		change(&o)
		b, _ := json.Marshal(o)
		poolExec(t, s, `UPDATE runtime_attempts SET cleanup_receipt=$2 WHERE decision=$1`, steps[1].decision, b)
	}
	for name, change := range map[string]func(*runtimewire.Object){
		"another incarnation":        func(o *runtimewire.Object) { o.Binding.Incarnation = "other" },
		"another runner boot":        func(o *runtimewire.Object) { o.Binding.BootID = "other" },
		"no termination observation": func(o *runtimewire.Object) { o.ProviderState = json.RawMessage(`{}`) },
	} {
		receipt(change)
		e := s.ReconcileRuntimeCleanup(ctx, k, "a", steps[0].decision)
		x, _ := s.Get(ctx, k)
		if e == nil || warmAttempts(t, s, k, "a")[0].cleanup == "confirmed" || x.Used.Micros != 10 {
			t.Fatal("a handed step was confirmed with", name, e, x)
		}
	}
	receipt(func(*runtimewire.Object) {})
	if e := s.ReconcileRuntimeCleanup(ctx, k, "a", steps[0].decision); e != nil {
		t.Fatal("the true receipt", e)
	}
	x, _ := s.Get(ctx, k)
	if warmAttempts(t, s, k, "a")[0].cleanup != "confirmed" || x.Used.Micros != 20 || x.Reserved.Micros != 0 {
		t.Fatal("end", warmAttempts(t, s, k, "a"), x)
	}
}
