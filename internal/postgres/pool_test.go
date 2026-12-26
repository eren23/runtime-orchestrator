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
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"sync"
	"testing"
	"time"
)

// poolConfig is the test pool p on the Kubernetes fixture f with the start setting and the pool size.
func poolConfig(f *runtimetest.Kubernetes, id, start string, size int) runtimewire.PoolConfig {
	cfg := testRuntimeConfig(&runtimeProvider{})
	cfg.Pool.ID, cfg.Pool.Start, cfg.Pool.PoolSize = id, start, size
	cfg.Provider, cfg.HTTP, cfg.Pool.SettlementMode = f.Provider, f.Provider.RunnerHTTP(), "reserved_maximum_estimate"
	if start == "warm" {
		cfg.Pool.StepVersion, cfg.Pool.ProfileRevision, cfg.Pool.OutputLimit = 2, "bounded-v2", program.MaxOutputV2
	}
	return cfg
}

// poolStep makes a run with one OCI agent on the pool of cfg and gives its first step input.
func poolStep(t *testing.T, s *Store, cfg runtimewire.PoolConfig, run string) (execution.Activation, program.Input, core.Scope) {
	t.Helper()
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: run}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 20}); e != nil {
		t.Fatal(e)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	return a, n.Input, k
}

// poolRows gives the state of each pool_pods row.
func poolRows(t *testing.T, s *Store) map[string]int {
	t.Helper()
	rows, e := s.pool.Query(context.Background(), `SELECT state FROM pool_pods`)
	if e != nil {
		t.Fatal(e)
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var state string
		rows.Scan(&state)
		out[state]++
	}
	return out
}

// claimedPod gives the pool pod of the attempt of a step, or "" for a fresh attempt.
func claimedPod(t *testing.T, s *Store, k core.Scope, in program.Input) string {
	t.Helper()
	r, e := s.readAttempt(context.Background(), k, in.AgentID, in.DecisionID)
	if e != nil {
		t.Fatal(e)
	}
	var p runtimewire.Placement
	json.Unmarshal(r.Placement, &p)
	return p.Pod
}

func drainPoolUntilEmpty(t *testing.T, s *Store) {
	t.Helper()
	for i := 0; i < 12; i++ {
		left, _ := s.DrainPool(context.Background(), false)
		if left == 0 {
			return
		}
	}
	t.Fatal("idle pods stayed", poolRows(t, s))
}

// Intent: a pool with no start keeps the fresh path of today, and bad pool settings are refused at start.
// Witness: the pool JSON, pool_pods, the placement and the cluster requests. Verdict: no pool row, no Pod, no Bind.
func TestPoolOffKeepsFreshPath(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	cfg := poolConfig(f, "p", "", 0)
	for _, bad := range []struct {
		start string
		size  int
		step  int
	}{{"pool", 0, 0}, {"pool", 9, 0}, {"fresh", 2, 0}, {"", 1, 0}, {"", -3, 0}, {"warm", 0, 2}, {"warm", 9, 2}, {"warm", 1, 0}, {"hot", 1, 0}} {
		c := cfg
		c.Pool.ID, c.Pool.Start, c.Pool.PoolSize, c.Pool.StepVersion = "bad", bad.start, bad.size, bad.step
		if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{c}, []byte(strings.Repeat("k", 32)), true); !errors.Is(e, core.ErrInvalid) {
			t.Fatal("bad pool setting accepted", bad, e)
		}
	}
	if raw, _ := json.Marshal(cfg.Pool); strings.Contains(string(raw), "start") || strings.Contains(string(raw), "pool_size") {
		t.Fatal("the pool JSON changed", string(raw))
	}
	slotConfigure(t, ctx, s, 4, cfg)
	if left, e := s.DrainPool(ctx, true); e != nil || left != 0 {
		t.Fatal("a fresh pool got idle pods", left, e)
	}
	a, in, k := poolStep(t, s, cfg, "run")
	if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	f.Mu.Lock()
	creates, binds := f.Creates, f.Binds
	f.Mu.Unlock()
	if pod := claimedPod(t, s, k, in); pod != "" || creates != 2 || binds != 0 || len(poolRows(t, s)) != 0 {
		t.Fatal("pool off changed the step", pod, creates, binds)
	}
}

// Intent: one ready pool pod and eight admissions at the same time, each in its own run. Witness: the placements of
// the attempts. Verdict: exactly one attempt has the pod, the others take the fresh path, and the pool row is gone.
func TestPoolOneClaimUnderConcurrency(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct = true
	cfg := poolConfig(f, "p", "pool", 1)
	slotConfigure(t, ctx, s, 16, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 1 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	type step struct {
		in program.Input
		k  core.Scope
	}
	steps := make([]step, 8)
	for i := range steps {
		_, in, k := poolStep(t, s, cfg, fmt.Sprintf("run%d", i))
		steps[i] = step{in, k}
	}
	start := make(chan struct{})
	errs := make([]error, len(steps))
	var wg sync.WaitGroup
	for i := range steps {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = s.admitRuntime(ctx, steps[i].in, cfg)
		}(i)
	}
	close(start)
	wg.Wait()
	pods := map[string]int{}
	for i, st := range steps {
		if errs[i] != nil {
			t.Fatal("admission", i, errs[i])
		}
		pods[claimedPod(t, s, st.k, st.in)]++
	}
	if len(pods) != 2 || pods[""] != 7 || len(poolRows(t, s)) != 0 {
		t.Fatal("claims", pods, poolRows(t, s))
	}
}

// Intent: a crash between the claim and Execute does not lose the pod or run the program two times.
// Faults: the process ends after the claim commits, then the reply of the first Bind is lost. Each read runs on a new
// store, as after a restart of the execution role. Witness: the runner counts, the launcher, the ledger and the cluster.
// Verdict: one Execute and one program start, a confirmed cleanup, the settled maximum, zero cluster objects.
func TestPoolCrashBetweenClaimAndExecute(t *testing.T) {
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	launch := &runtimeLauncher{}
	f := runtimetest.NewKubernetes(t, launch)
	f.Distinct = true
	cfg := poolConfig(f, "p", "pool", 1)
	slotConfigure(t, ctx, s, 4, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 1 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	a, in, k := poolStep(t, s, cfg, "run")
	if _, e := s.admitRuntime(ctx, in, cfg); e != nil || claimedPod(t, s, k, in) == "" {
		t.Fatal("claim", e)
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
	r := restart()
	if _, pr, e := runtimeStepToEnd(ctx, r, a, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	var e error
	for i := 0; i < 6; i++ {
		if e = r.ReconcileRuntimeCleanup(ctx, k, "a", in.DecisionID); e == nil {
			break
		}
	}
	f.Mu.Lock()
	binds, executes, creates, left := f.Binds, f.Executes, f.Creates, len(f.Objects)
	f.Mu.Unlock()
	if e != nil || binds != 2 || executes != 1 || launch.calls != 1 || creates != 2 || left != 0 {
		t.Fatal("crash", e, binds, executes, launch.calls, creates, left)
	}
	var released bool
	var cleanup string
	r.pool.QueryRow(ctx, `SELECT released,cleanup FROM runtime_attempts`).Scan(&released, &cleanup)
	x, _ := r.Get(ctx, k)
	if !released || cleanup != "confirmed" || x.Reserved.Micros != 0 || x.Used.Micros != 10 {
		t.Fatal("ledger", released, cleanup, x)
	}
}

// Intent: idle pods do not stay after a crash or a stop. Fault: a crash leaves two ready pods and one pod whose Secret
// reply was lost. Action: a new store retires them and drains (the start), then refills and stops (the stop).
// Witness: pool_pods and the cluster objects. Verdict: no row, no object, and no new pod during the stop.
func TestPoolIdleCleanupAtStopAndAfterCrash(t *testing.T) {
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct, f.GC = true, true
	cfg := poolConfig(f, "p", "pool", 3)
	slotConfigure(t, ctx, s, 8, cfg)
	f.Mu.Lock()
	f.LoseSecret = true
	f.Mu.Unlock()
	s.DrainPool(ctx, true)
	if rows := poolRows(t, s); rows["ready"] != 2 || rows["creating"] != 1 {
		t.Fatal("crash state", rows)
	}
	r, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, r)
	defer r.Close()
	if e = r.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	if e = r.RetirePool(ctx); e != nil {
		t.Fatal(e)
	}
	drainPoolUntilEmpty(t, r)
	f.Mu.Lock()
	left := len(f.Objects)
	f.Mu.Unlock()
	if left != 0 {
		t.Fatal("objects after the crash", left)
	}
	if _, e = r.DrainPool(ctx, true); e != nil || poolRows(t, r)["ready"] != 3 {
		t.Fatal("refill", poolRows(t, r), e)
	}
	f.Mu.Lock()
	creates := f.Creates
	f.Mu.Unlock()
	if e = r.RetirePool(ctx); e != nil {
		t.Fatal(e)
	}
	drainPoolUntilEmpty(t, r)
	f.Mu.Lock()
	left, after := len(f.Objects), f.Creates
	f.Mu.Unlock()
	if left != 0 || after != creates {
		t.Fatal("stop", left, after, creates)
	}
}

// Intent: idle pods hold slots of the plane pod limit. Witness: admission results with a limit of 3.
// Verdict: the refill keeps one slot free, a fresh step gets ErrBusy when idle pods hold the slots, a claim needs no
// free slot, and the refill adds no pod when the limit is full.
func TestPoolPodsCountAgainstSlots(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct = true
	pool, fresh := poolConfig(f, "p", "pool", 3), poolConfig(f, "q", "", 0)
	slotConfigure(t, ctx, s, 3, pool, fresh)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 2 {
		t.Fatal("refill keeps one slot free", poolRows(t, s), e)
	}
	_, in1, _ := poolStep(t, s, fresh, "run1")
	if _, e := s.admitRuntime(ctx, in1, fresh); e != nil {
		t.Fatal(e)
	}
	_, in2, _ := poolStep(t, s, fresh, "run2")
	if _, e := s.admitRuntime(ctx, in2, fresh); !errors.Is(e, capacity.ErrBusy) {
		t.Fatal("idle pods did not hold slots", e)
	}
	_, in3, k3 := poolStep(t, s, pool, "run3")
	if _, e := s.admitRuntime(ctx, in3, pool); e != nil || claimedPod(t, s, k3, in3) == "" {
		t.Fatal("a claim needed a free slot", e)
	}
	if _, e := s.DrainPool(ctx, true); e != nil || len(poolRows(t, s)) != 1 {
		t.Fatal("refill over the limit", poolRows(t, s), e)
	}
}

// poolExec runs one SQL statement of a test step.
func poolExec(t *testing.T, s *Store, sql string, args ...any) {
	t.Helper()
	if _, e := s.pool.Exec(context.Background(), sql, args...); e != nil {
		t.Fatal(sql, e)
	}
}

// clusterWrites counts the requests to the cluster that are not a GET.
func clusterWrites(f *runtimetest.Kubernetes) int {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	n := 0
	for _, r := range f.Requests {
		if !strings.HasPrefix(r, "GET ") {
			n++
		}
	}
	return n
}

func objectCount(f *runtimetest.Kubernetes) int {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	return len(f.Objects)
}

// Intent: a step claims only a ready pod that is younger than IdleSeconds. Preconditions: four ready pods, then one
// becomes creating, one retiring and one older than IdleSeconds. Witness: the placement and pool_pods.
// Verdict: the first step claims the one ready young pod, the second step takes the fresh path, and three rows stay.
func TestPoolClaimTakesOnlyFreshReadyPods(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct = true
	cfg := poolConfig(f, "p", "pool", 4)
	slotConfigure(t, ctx, s, 16, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 4 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	poolExec(t, s, `WITH r AS (SELECT id,row_number() OVER (ORDER BY created_at) n FROM pool_pods) UPDATE pool_pods p SET state=CASE r.n WHEN 1 THEN 'creating' WHEN 2 THEN 'retiring' ELSE p.state END, created_at=CASE r.n WHEN 3 THEN p.created_at-interval '121 seconds' ELSE p.created_at END FROM r WHERE p.id=r.id`)
	var young string
	if e := s.pool.QueryRow(ctx, `SELECT id FROM pool_pods WHERE state='ready' AND created_at>clock_timestamp()-interval '60 seconds'`).Scan(&young); e != nil {
		t.Fatal(e)
	}
	_, in1, k1 := poolStep(t, s, cfg, "run1")
	if _, e := s.admitRuntime(ctx, in1, cfg); e != nil || claimedPod(t, s, k1, in1) != young {
		t.Fatal("the young ready pod was not claimed", e, claimedPod(t, s, k1, in1))
	}
	_, in2, k2 := poolStep(t, s, cfg, "run2")
	if _, e := s.admitRuntime(ctx, in2, cfg); e != nil || claimedPod(t, s, k2, in2) != "" || len(poolRows(t, s)) != 3 {
		t.Fatal("a creating, retiring or old pod was claimed", e, claimedPod(t, s, k2, in2), poolRows(t, s))
	}
}

// Intent: an idle pod older than IdleSeconds is retired and cleaned up, also with no refill. Witness: pool_pods and the
// cluster objects. Verdict: no row and no object.
func TestPoolExpiresIdlePods(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct = true
	cfg := poolConfig(f, "p", "pool", 1)
	slotConfigure(t, ctx, s, 4, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 1 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	poolExec(t, s, `UPDATE pool_pods SET created_at=created_at-interval '121 seconds'`)
	drainPoolUntilEmpty(t, s)
	if n := objectCount(f); n != 0 {
		t.Fatal("objects of an expired pod", n)
	}
}

// Intent: a pod that never gets ready is deleted after the ready deadline of its pool, and its row ends only after the
// cluster has no object of it. After three such pods in a row, the refill of the pool pauses and records why.
// Fault: each Sandbox stays not ready. Witness: the DELETE count, the cluster objects, pool_pods and pool_refill.
// Verdict: three DELETE requests, no object, no row, a paused refill with a reason, and no new pod in the pause.
func TestPoolNeverReadyPodIsDeletedAndRefillPauses(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct, f.NotReady, f.GC = true, true, true
	cfg := poolConfig(f, "p", "pool", 1)
	slotConfigure(t, ctx, s, 4, cfg)
	for failure := 1; failure <= 3; failure++ {
		s.DrainPool(ctx, true)
		if rows := poolRows(t, s); rows["creating"] != 1 || len(rows) != 1 {
			t.Fatal("a not ready pod", failure, rows)
		}
		poolExec(t, s, `UPDATE pool_pods SET created_at=created_at-$1*interval '1 second'`, cfg.Pool.ProvisionSeconds+1)
		drainPoolUntilEmpty(t, s)
	}
	f.Mu.Lock()
	deletes, creates := f.StopDeletes, f.Creates
	f.Mu.Unlock()
	var failures int
	var reason string
	var paused bool
	if e := s.pool.QueryRow(ctx, `SELECT failures,reason,after>clock_timestamp() FROM pool_refill WHERE pool='p'`).Scan(&failures, &reason, &paused); e != nil {
		t.Fatal(e)
	}
	if deletes != 3 || objectCount(f) != 0 || failures != 3 || reason == "" || !paused {
		t.Fatal("never ready", deletes, objectCount(f), failures, reason, paused)
	}
	if _, e := s.DrainPool(ctx, true); e != nil || len(poolRows(t, s)) != 0 || f.Creates != creates {
		t.Fatal("the refill did not pause", e, poolRows(t, s))
	}
}

// Intent: a pod whose Sandbox create was refused (a full quota) frees its slot. Fault: the API refuses the Sandbox.
// Witness: pool_pods, the admissions of a fresh pool with a plane limit of 3. Verdict: no row, and three fresh steps
// get the three slots.
func TestPoolPodWithNoSandboxFreesItsSlot(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct, f.RefuseSandbox = true, true
	pool, fresh := poolConfig(f, "p", "pool", 1), poolConfig(f, "q", "", 0)
	slotConfigure(t, ctx, s, 3, pool, fresh)
	s.DrainPool(ctx, true)
	if rows := poolRows(t, s); rows["creating"] != 1 {
		t.Fatal("a refused pod", rows)
	}
	poolExec(t, s, `UPDATE pool_pods SET created_at=created_at-$1*interval '1 second'`, pool.Pool.ProvisionSeconds+1)
	drainPoolUntilEmpty(t, s)
	for i := 0; i < 3; i++ {
		_, in, _ := poolStep(t, s, fresh, fmt.Sprintf("run%d", i))
		if _, e := s.admitRuntime(ctx, in, fresh); e != nil {
			t.Fatal("the refused pod kept a slot", i, e)
		}
	}
}

// Intent: the pool lane respects a recovery hold and the admission namespace, as the cleanup of an attempt does.
// Fault: a hold, with ready rows and with retired rows. Action: retire and drain passes, then a protected
// recovery_transport proof for one pod, then the end of the hold. Witness: the writes to the cluster and pool_pods.
// Verdict: no write and no row change in the hold, the proof cleans up only its pod, the rest follows the hold, and a
// ready pod of another admission namespace is never claimed.
func TestPoolLaneRespectsRecoveryHold(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct = true
	cfg := poolConfig(f, "p", "pool", 2)
	slotConfigure(t, ctx, s, 8, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 2 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	hold := func(held bool) { poolExec(t, s, `UPDATE recovery_authority SET held=$1`, held) }
	hold(true)
	before := clusterWrites(f)
	if e := s.RetirePool(ctx); !errors.Is(e, core.ErrDenied) {
		t.Fatal("retire in a hold", e)
	}
	for i := 0; i < 12; i++ {
		s.DrainPool(ctx, true)
	}
	if rows := poolRows(t, s); rows["ready"] != 2 || clusterWrites(f) != before {
		t.Fatal("the lane worked in a hold", rows, clusterWrites(f)-before)
	}
	hold(false)
	if e := s.RetirePool(ctx); e != nil {
		t.Fatal(e)
	}
	hold(true)
	for i := 0; i < 12; i++ {
		s.DrainPool(ctx, false)
	}
	if rows := poolRows(t, s); rows["retiring"] != 2 || clusterWrites(f) != before {
		t.Fatal("a cleanup in a hold", rows, clusterWrites(f)-before)
	}
	var id string
	if e := s.pool.QueryRow(ctx, `SELECT id FROM pool_pods ORDER BY id LIMIT 1`).Scan(&id); e != nil {
		t.Fatal(e)
	}
	state, e := s.RecoveryState(ctx)
	if e != nil {
		t.Fatal(e)
	}
	proof := recoveryProof("pool-cleanup", "recovery_transport", core.Scope{}, id, "pool", id)
	proof.Generation = state.Generation
	proof.Coverage = append(proof.Coverage, "runtime_cleanup")
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e = s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 12; i++ {
		s.DrainPool(ctx, false)
	}
	var left string
	if e = s.pool.QueryRow(ctx, `SELECT id FROM pool_pods`).Scan(&left); e != nil || left == id {
		t.Fatal("the proof did not clean up its pod only", poolRows(t, s), e)
	}
	hold(false)
	drainPoolUntilEmpty(t, s)
	if n := objectCount(f); n != 0 {
		t.Fatal("objects after the hold", n)
	}
	if _, e = s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 2 {
		t.Fatal("refill after the hold", poolRows(t, s), e)
	}
	poolExec(t, s, `UPDATE pool_pods SET namespace='restored'`)
	_, in, k := poolStep(t, s, cfg, "run")
	if _, e = s.admitRuntime(ctx, in, cfg); e != nil || claimedPod(t, s, k, in) != "" {
		t.Fatal("a pod of another admission namespace was claimed", e)
	}
}

// Intent: a new pool ID replaces a pool (a change of its settings). The rows of the removed pool are retired and cleaned
// up with the provider of the same cluster, so they do not keep slots. Witness: pool_pods, the cluster objects and
// four fresh admissions with a plane limit of 4. Verdict: no row, no object, four admitted steps.
func TestPoolRowsOfRemovedPoolAreCleanedUp(t *testing.T) {
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct = true
	old, next := poolConfig(f, "p", "pool", 2), poolConfig(f, "q", "", 0)
	old.Pool.ProviderBinding, next.Pool.ProviderBinding = f.Provider.ConfigurationDigest(), f.Provider.ConfigurationDigest()
	slotConfigure(t, ctx, s, 4, old)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 2 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	r, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	bindFixtureRecovery(t, r)
	if e = r.ConfigureRuntime(ctx, []runtimewire.PoolConfig{next}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	drainPoolUntilEmpty(t, r)
	if n := objectCount(f); n != 0 {
		t.Fatal("objects of the removed pool", n)
	}
	for i := 0; i < 4; i++ {
		_, in, _ := poolStep(t, r, next, fmt.Sprintf("run%d", i))
		if _, e = r.admitRuntime(ctx, in, next); e != nil {
			t.Fatal("a row of the removed pool kept a slot", i, e)
		}
	}
}

// Intent: one row that fails does not stop the pass. Fault: a retiring row with a placement of no pool.
// Witness: the error of the pass, pool_pods. Verdict: no error, a full pool, and the reason of the bad row.
func TestPoolBadRowDoesNotStopThePass(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct = true
	cfg := poolConfig(f, "p", "pool", 2)
	slotConfigure(t, ctx, s, 8, cfg)
	poolExec(t, s, `INSERT INTO pool_pods(id,pool,placement,object,state) VALUES('bad','gone','{}','{}','retiring')`)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 2 {
		t.Fatal("a bad row stopped the pass", poolRows(t, s), e)
	}
	var reason string
	if e := s.pool.QueryRow(ctx, `SELECT reason FROM pool_pods WHERE id='bad'`).Scan(&reason); e != nil || reason == "" {
		t.Fatal("no reason", reason, e)
	}
}

// Intent: after a restore and a cleared hold, a pool pod row of the old admission namespace is not cleaned up without
// a protected proof. The old plane can have claimed that pod for a step that the backup lost.
// Fault: the namespace of a ready row changes (a restore). Witness: the cluster requests for the pod and pool_pods.
// Verdict: no request for the pod and the row stays with the reason "denied". With a proof, the cleanup ends.
func TestPoolRestoredRowNeedsProof(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.Distinct = true
	cfg := poolConfig(f, "p", "pool", 1)
	slotConfigure(t, ctx, s, 4, cfg)
	if _, e := s.DrainPool(ctx, true); e != nil || poolRows(t, s)["ready"] != 1 {
		t.Fatal("refill", poolRows(t, s), e)
	}
	var id string
	if e := s.pool.QueryRow(ctx, `SELECT id FROM pool_pods`).Scan(&id); e != nil {
		t.Fatal(e)
	}
	requests := func() int {
		f.Mu.Lock()
		defer f.Mu.Unlock()
		n := 0
		for _, r := range f.Requests {
			if strings.Contains(r, "rt-"+id[:48]) {
				n++
			}
		}
		return n
	}
	poolExec(t, s, `UPDATE pool_pods SET namespace='restored'`)
	before := requests()
	for i := 0; i < 6; i++ {
		s.DrainPool(ctx, false)
	}
	var reason string
	if e := s.pool.QueryRow(ctx, `SELECT reason FROM pool_pods WHERE id=$1 AND state='retiring'`, id).Scan(&reason); e != nil || reason != core.ErrDenied.Error() || requests() != before {
		t.Fatal("a restored row was cleaned up with no proof", reason, e, requests()-before)
	}
	state, e := s.RecoveryState(ctx)
	if e != nil {
		t.Fatal(e)
	}
	proof := recoveryProof("pool-restored", "recovery_transport", core.Scope{}, id, "pool", id)
	proof.Generation = state.Generation
	proof.Coverage = append(proof.Coverage, "runtime_cleanup")
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e = s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	drainPoolUntilEmpty(t, s)
	if n := objectCount(f); n != 0 {
		t.Fatal("objects of the restored pod", n)
	}
}
