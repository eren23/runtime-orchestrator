package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
	kube "github.com/eren23/runtime-orchestrator/internal/runtime/kubernetes"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestConnectedKubernetesLostSecretAndGuardedCleanup(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	launch := &runtimeLauncher{}
	f := runtimetest.NewKubernetes(t, launch)
	f.LoseSecret = true
	cfg := testRuntimeConfig(&runtimeProvider{})
	cfg.Provider = f.Provider
	cfg.HTTP = f.Provider.RunnerHTTP()
	cfg.Pool.SettlementMode = "reserved_maximum_estimate"
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Micros: 20})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)})
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	// The lost Secret reply leaves the step open: the read gives no error and no result.
	if _, pr, e := s.RemoteStepProgress(ctx, a, n.Input); e != nil || pr.State == runtimewire.Completed {
		t.Fatal("lost reply not uncertain", pr, e)
	}
	if _, pr, e := runtimeStepToEnd(ctx, s, a, n.Input); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	for i := 0; i < 3; i++ {
		e = s.ReconcileRuntimeCleanup(ctx, k, "a", n.Input.DecisionID)
		if e == nil {
			break
		}
	}
	if e != nil {
		t.Fatal(e)
	}
	f.Mu.Lock()
	creates, executes, residue := f.Creates, f.Executes, len(f.Objects)
	f.Mu.Unlock()
	if creates != 2 || executes != 1 || residue != 0 || launch.calls != 1 {
		t.Fatal(creates, executes, residue, launch.calls)
	}
	metadata, e := s.AttemptMetadata(ctx, k, "a", "runtime", n.Input.DecisionID, 20, "")
	if e != nil || len(metadata) != 1 || metadata[0]["settlement_kind"] != "reserved_maximum_estimate" {
		t.Fatal(metadata, e)
	}
	h := httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"good": {OrganizationID: "org", Subject: "reader", Role: httpapi.Reader}, "foreign": {OrganizationID: "elsewhere", Subject: "reader", Role: httpapi.Reader}}))
	for token, want := range map[string]int{"good": 200, "foreign": 404} {
		q := httptest.NewRequest("GET", "/v1/experiments/run/agents/a/runtime-attempts/"+n.Input.DecisionID, nil)
		q.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, q)
		if w.Code != want {
			t.Fatal(token, w.Code, w.Body.String())
		}
		if want == 200 {
			var view map[string]any
			if json.Unmarshal(w.Body.Bytes(), &view) != nil || view["billing_final"] != false || view["termination_confirmed"] != true {
				t.Fatal(w.Body.String())
			}
			for _, private := range []string{"RunnerURL", "Credential", "ProviderState", "127.0.0.1", "tls.key"} {
				if strings.Contains(w.Body.String(), private) {
					t.Fatal("private metadata leaked", private)
				}
			}
		}
	}

	x, _ := s.Get(ctx, k)
	if x.Reserved.Micros != 0 || x.Used.Micros != 10 {
		t.Fatal(x)
	}
}

func TestConnectedKubernetesCancelledBootstrapOnlyCleansExistingResources(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	launch := &runtimeLauncher{}
	f := runtimetest.NewKubernetes(t, launch)
	f.LoseSecret = true
	cfg := testRuntimeConfig(&runtimeProvider{})
	cfg.Provider = f.Provider
	cfg.HTTP = f.Provider.RunnerHTTP()
	cfg.Pool.SettlementMode = "reserved_maximum_estimate"
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Micros: 20})
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)})
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	if _, pr, e := s.RemoteStepProgress(ctx, a, n.Input); e != nil || pr.State == runtimewire.Completed {
		t.Fatal("expected reply loss", pr, e)
	}
	if _, e = s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", ExpectedRevision: 1, Kind: core.CommandCancel, Payload: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	if _, pr, e := s.RemoteStepProgress(ctx, a, n.Input); e == nil {
		t.Fatal("revoked bootstrap executed", pr)
	}
	for i := 0; i < 5; i++ {
		e = s.ReconcileRuntimeCleanup(ctx, k, "a", n.Input.DecisionID)
		if e == nil {
			break
		}
	}
	if e != nil {
		t.Fatal(e)
	}
	f.Mu.Lock()
	creates, executes, left := f.Creates, f.Executes, len(f.Objects)
	f.Mu.Unlock()
	if creates != 2 || executes != 0 || launch.calls != 0 || left != 0 {
		t.Fatal(creates, executes, launch.calls, left)
	}
	x, _ := s.Get(ctx, k)
	if x.Reserved.Micros != 0 || x.Used.Micros != 10 {
		t.Fatal(x)
	}
}

// kubernetesAttempt gives the input of one OCI agent on a progress version 1 pool of the Kubernetes fake. No step ran.
// wrap can replace the provider of the pool.
func kubernetesAttempt(t *testing.T, wrap func(*kube.Client) runtimewire.Provider) (*Store, *runtimetest.Kubernetes, execution.Activation, program.Input) {
	t.Helper()
	s, _ := database(t)
	ctx := context.Background()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	cfg := testRuntimeConfig(&runtimeProvider{})
	cfg.Provider = f.Provider
	if wrap != nil {
		cfg.Provider = wrap(f.Provider)
	}
	cfg.HTTP = f.Provider.RunnerHTTP()
	cfg.Pool.SettlementMode = "reserved_maximum_estimate"
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Micros: 20})
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)})
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	return s, f, a, n.Input
}

// This is the fault of a trial of 2026-11-14 on a real cluster. The pod of a step changed
// between the read and the finalizer patch, and Kubernetes rejected the patch. The provider can send a second
// patch, but it gave the conflict to the store. The store gave it to the workflow, and the workflow blocked the agent.
// Fault: the API rejects the first finalizer patch of the pod.
// Witness: the count of finalizer patches in the fake, and the attempt row in PostgreSQL.
// Verdict: no observation of the step gives an error, the step gets its result, and the fake has two patches.
func TestProgressStepSurvivesARejectedFinalizerPatch(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	f.ConflictAdds = 1
	cfg := progressConfig(nil)
	cfg.Provider, cfg.HTTP = f.Provider, f.Provider.RunnerHTTP()
	cfg.Pool.SettlementMode = "reserved_maximum_estimate"
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 100}); e != nil {
		t.Fatal(e)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	next, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	state := runtimewire.Unknown
	for i := 0; i < 40 && state != runtimewire.Completed; i++ {
		_, progress, e := s.RemoteStepProgress(ctx, a, next.Input)
		if e != nil {
			t.Fatalf("observation %d: the rejected patch stopped the step: %v", i+1, e)
		}
		if state = progress.State; state != runtimewire.Completed {
			time.Sleep(50 * time.Millisecond)
		}
	}
	var attempt string
	if e = s.pool.QueryRow(ctx, `SELECT state FROM runtime_attempts WHERE agent='a'`).Scan(&attempt); e != nil || state != runtimewire.Completed || attempt != "result" {
		t.Fatal("the step has no result", state, attempt, e)
	}
	f.Mu.Lock()
	patches := f.AddPatches
	f.Mu.Unlock()
	if patches != 2 {
		t.Fatal("finalizer patches", patches)
	}
}

// stoppedAfterSandbox is a worker that stops between the Sandbox create and the Secret create.
// The save that comes after the Sandbox create fails, so the saved phase stays sandbox_dispatched.
type stoppedAfterSandbox struct{ *kube.Client }

func (w stoppedAfterSandbox) Progress(ctx context.Context, p runtimewire.Placement, o runtimewire.Object, save func(runtimewire.Object) error) (runtimewire.Object, error) {
	saves := 0
	return w.Client.Progress(ctx, p, o, func(o runtimewire.Object) error {
		if saves++; saves == 2 {
			return errors.New("worker stopped")
		}
		return save(o)
	})
}

// Guard: a Sandbox with no Secret has no exact identity. Cleanup sends no write for it, and it does not create
// the Secret. After the Sandbox goes away, a 404 reply is not termination evidence. The reservation stays held.
func TestSandboxWithoutSecretStaysUnknownAndSendsNoWrite(t *testing.T) {
	s, f, a, in := kubernetesAttempt(t, func(c *kube.Client) runtimewire.Provider { return stoppedAfterSandbox{c} })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// The failed save stops the read. The progress path gives no error and no result for a provider failure.
	if _, pr, e := s.RemoteStepProgress(ctx, a, in); e != nil || pr.State == runtimewire.Completed {
		t.Fatal("the worker did not stop", pr, e)
	}
	r, e := s.readAttempt(ctx, in.Scope, "a", in.DecisionID)
	if e != nil || r.State != "creating" || !strings.Contains(string(r.Object), "sandbox_dispatched") {
		t.Fatal("precondition: saved phase", r.State, string(r.Object), e)
	}
	name := "rt-" + r.Attempt[:48]
	f.Mu.Lock()
	sandbox, secret, before := f.Objects["sandboxes/"+name] != nil, f.Objects["secrets/"+name] != nil, len(f.Requests)
	f.Mu.Unlock()
	if !sandbox || secret {
		t.Fatal("precondition: Sandbox with no Secret", sandbox, secret)
	}
	drain := func() error {
		if _, e := s.pool.Exec(ctx, `UPDATE runtime_cleanup_schedule SET next_at=now()-interval '1 second'`); e != nil {
			t.Fatal(e)
		}
		return s.DrainRuntimeCleanup(ctx)
	}
	for pass := 1; pass <= 16; pass++ {
		if e := drain(); !errors.Is(e, runtimewire.ErrUnknown) {
			t.Fatalf("pass %d: error=%v", pass, e)
		}
		if pass == 1 {
			// The controller deletes the Sandbox at its shutdown time.
			f.Mu.Lock()
			f.Objects = map[string]map[string]any{}
			f.Mu.Unlock()
		}
	}
	if e := drain(); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("more than 16 automatic passes", e)
	}
	f.Mu.Lock()
	for _, q := range f.Requests[before:] {
		if !strings.HasPrefix(q, "GET ") {
			t.Fatal("cleanup sent a write", q)
		}
	}
	executes := f.Executes
	f.Mu.Unlock()
	var cleanup string
	var held bool
	if e := s.pool.QueryRow(ctx, `SELECT a.cleanup,NOT a.released FROM runtime_attempts a`).Scan(&cleanup, &held); e != nil || cleanup != "unknown" || !held {
		t.Fatal("absence released the physical allocation", cleanup, held, e)
	}
	x, _ := s.Get(ctx, in.Scope)
	if x.Reserved.Micros != 10 || x.Used.Micros != 0 || executes != 0 {
		t.Fatal("absence settled the reservation", x, executes)
	}
}

// The Sandbox controller deletes a Sandbox at its shutdown time, and the first cleanup pass comes after that
// time. An attempt in creating that cannot reach Execute has no finalizer on its pod, so its termination
// evidence goes away with the Sandbox. A fence or a block must make the first cleanup pass due at once.
func creatingAttemptCleanupIsDue(t *testing.T, stop func(context.Context, *Store, execution.Activation) error) {
	s, f, a, in := kubernetesAttempt(t, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	f.LoseSecret = true
	if _, pr, e := s.RemoteStepProgress(ctx, a, in); e != nil || pr.State == runtimewire.Completed {
		t.Fatal("expected reply loss", pr, e)
	}
	if r, e := s.readAttempt(ctx, in.Scope, "a", in.DecisionID); e != nil || r.State != "creating" {
		t.Fatal("precondition: attempt in creating", r.State, e)
	}
	if e := stop(ctx, s, a); e != nil {
		t.Fatal(e)
	}
	// The first pass comes with no change of the clock and no change of the schedule by the test.
	if e := s.DrainRuntimeCleanup(ctx); !errors.Is(e, runtimewire.ErrUnknown) {
		t.Fatal("the first cleanup pass is not due after the stop", e)
	}
	var attempts int
	if e := s.pool.QueryRow(ctx, `SELECT attempts FROM runtime_cleanup_schedule`).Scan(&attempts); e != nil || attempts != 1 {
		t.Fatal("cleanup attempts", attempts, e)
	}
	// The later passes come after a gap (runtime_maintenance.go). The test makes each one due.
	e := runtimewire.ErrUnknown
	for pass := 2; pass <= 6 && e != nil; pass++ {
		if _, e = s.pool.Exec(ctx, `UPDATE runtime_cleanup_schedule SET next_at=now()-interval '1 second'`); e != nil {
			t.Fatal(e)
		}
		e = s.DrainRuntimeCleanup(ctx)
	}
	if e != nil {
		t.Fatal("cleanup did not finish", e)
	}
	f.Mu.Lock()
	executes, left := f.Executes, len(f.Objects)
	f.Mu.Unlock()
	var cleanup string
	var held bool
	if e = s.pool.QueryRow(ctx, `SELECT a.cleanup,NOT a.released FROM runtime_attempts a`).Scan(&cleanup, &held); e != nil || cleanup != "confirmed" || held {
		t.Fatal("physical allocation", cleanup, held, e)
	}
	x, _ := s.Get(ctx, in.Scope)
	if x.Reserved.Micros != 0 || executes != 0 || left != 0 {
		t.Fatal(x, executes, left)
	}
}
func TestCancelInCreatingMakesFirstCleanupPassDue(t *testing.T) {
	for _, kind := range []core.CommandKind{core.CommandCancel, core.CommandRevoke} {
		t.Run(string(kind), func(t *testing.T) {
			creatingAttemptCleanupIsDue(t, func(ctx context.Context, s *Store, a execution.Activation) error {
				_, e := s.Accept(ctx, a.Scope, core.Command{OperationID: "stop", IdempotencyKey: "stop", ExpectedRevision: 1, Kind: kind, Payload: []byte(`{}`)})
				return e
			})
		})
	}
}

// No dispatch checkpoint means Kubernetes has received no create. Cleanup must
// fence a late checkpoint, settle the existing hold, and allow retention close.
func TestCancelledNullObjectCleanupFencesCreateAndClosesRun(t *testing.T) {
	for _, scenario := range []string{"creating", "intent", "settlement retry"} {
		t.Run(scenario, func(t *testing.T) {
			s, f, a, in := kubernetesAttempt(t, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			w := closeWitness(t, s)
			cfg := s.runtimePools[in.Program.OCI.PoolID]
			r, e := s.admitRuntime(ctx, in, cfg)
			if e != nil {
				t.Fatal(e)
			}
			if scenario != "intent" {
				if won, e := s.runtimeTransition(ctx, in, "intent", "creating"); e != nil || !won {
					t.Fatal("precondition: transition to creating", won, e)
				}
			}
			var state, effect string
			var nullObject bool
			if e := w.QueryRow(ctx, `SELECT r.state,r.object IS NULL,e.state FROM runtime_attempts r JOIN effects e ON e.org=r.org AND e.run=r.run AND e.operation=r.attempt WHERE r.org=$1 AND r.run=$2`, in.Scope.OrganizationID, in.Scope.ExperimentID).Scan(&state, &nullObject, &effect); e != nil || !nullObject || (scenario == "intent" && (state != "intent" || effect != "reserved")) || (scenario != "intent" && (state != "creating" || effect != "dispatched")) {
				t.Fatal("precondition: attempt before its first checkpoint", state, nullObject, effect, e)
			}
			var p runtimewire.Placement
			if e := json.Unmarshal(r.Placement, &p); e != nil {
				t.Fatal(e)
			}
			p.Credential = s.attemptKey(r.Attempt)
			// Model an already-running Progress still holding its original NULL CAS.
			lateSave := s.providerSaver(ctx, in.Scope, in.AgentID, in.DecisionID, nil, &in)
			closeEndActivation(t, ctx, s, a, "workflow_terminal")
			fenceRetention(t, s, in.Scope)
			if scenario == "settlement retry" {
				if _, e := w.Exec(ctx, `CREATE FUNCTION fail_runtime_settlement() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF NEW.state='succeeded' THEN RAISE EXCEPTION 'injected settlement failure'; END IF; RETURN NEW; END $$; CREATE TRIGGER fail_runtime_settlement BEFORE UPDATE ON effects FOR EACH ROW EXECUTE FUNCTION fail_runtime_settlement()`); e != nil {
					t.Fatal(e)
				}
				if e := s.ReconcileRuntimeCleanup(ctx, in.Scope, in.AgentID, in.DecisionID); e == nil || !strings.Contains(e.Error(), "injected settlement failure") {
					t.Fatal("cleanup did not reach settlement after fencing the NULL object", e)
				}
				var cleanup string
				var released bool
				if e := w.QueryRow(ctx, `SELECT state,object IS NULL,cleanup,released FROM runtime_attempts WHERE org=$1 AND run=$2`, in.Scope.OrganizationID, in.Scope.ExperimentID).Scan(&state, &nullObject, &cleanup, &released); e != nil || state != "result" || !nullObject || cleanup != "unknown" || !released {
					t.Fatal("fence must survive interrupted settlement", state, nullObject, cleanup, released, e)
				}
				if _, e := w.Exec(ctx, `DROP TRIGGER fail_runtime_settlement ON effects; DROP FUNCTION fail_runtime_settlement()`); e != nil {
					t.Fatal(e)
				}
			}
			if e := s.ReconcileRuntimeCleanup(ctx, in.Scope, in.AgentID, in.DecisionID); e != nil {
				t.Fatal("cancelled NULL-object attempt must confirm cleanup", e)
			}
			var cleanup string
			var released bool
			var receipt []byte
			var reserved, used, actual int64
			if e := w.QueryRow(ctx, `SELECT r.state,r.object IS NULL,r.cleanup,r.released,r.cleanup_receipt,e.state,e.actual_micros,x.reserved_micros,x.used_micros FROM runtime_attempts r JOIN effects e ON e.org=r.org AND e.run=r.run AND e.operation=r.attempt JOIN experiments x ON x.org=r.org AND x.id=r.run WHERE r.org=$1 AND r.run=$2`, in.Scope.OrganizationID, in.Scope.ExperimentID).Scan(&state, &nullObject, &cleanup, &released, &receipt, &effect, &actual, &reserved, &used); e != nil {
				t.Fatal(e)
			}
			var observed runtimewire.Object
			if state != "result" || !nullObject || cleanup != "confirmed" || !released || effect != "succeeded" || reserved != 0 || used != cfg.Pool.Maximum.Micros || actual != cfg.Pool.Maximum.Micros {
				t.Fatal("cleanup, fence and settlement witness", state, nullObject, cleanup, released, effect, reserved, used, actual)
			}
			if json.Unmarshal(receipt, &observed) != nil || !observed.Terminated || !observed.CleanupComplete || observed.BillingFinal || observed.Binding != p.Binding || observed.InputDigest != p.InputDigest || observed.Usage != cfg.Pool.Maximum || observed.SettlementKind != "reserved_maximum_estimate" || observed.SettlementSource != "configured_pool_reserved_maximum:"+cfg.Pool.ProfileRevision || !strings.Contains(string(receipt), "no_provider_object_created") {
				t.Fatal("no-create receipt must retain the existing estimate semantics", string(receipt))
			}
			if _, _, e := s.RemoteStepProgress(ctx, a, in); !errors.Is(e, core.ErrDenied) && !errors.Is(e, core.ErrConflict) {
				t.Fatal("late RemoteStepProgress escaped the cleanup fence", e)
			}
			if _, e := f.Provider.Progress(ctx, p, runtimewire.Object{}, lateSave); !errors.Is(e, core.ErrDenied) && !errors.Is(e, core.ErrConflict) {
				t.Fatal("late Progress escaped the cleanup fence", e)
			}
			closeRun(t, s, in.Scope)
			closePhase(t, ctx, w, in.Scope, "closed")
			f.Mu.Lock()
			creates, executes, left, requests := f.Creates, f.Executes, len(f.Objects), len(f.Requests)
			f.Mu.Unlock()
			if creates != 0 || executes != 0 || left != 0 || requests != 0 {
				t.Fatal("NULL-object cleanup or late admission reached Kubernetes", creates, executes, left, requests)
			}
		})
	}
}

func TestBlockedCreatingAttemptMakesFirstCleanupPassDue(t *testing.T) {
	creatingAttemptCleanupIsDue(t, func(ctx context.Context, s *Store, a execution.Activation) error {
		return s.BlockActivation(ctx, a, "progression_failed")
	})
}

// Guard: a fence and a block change the cleanup time of an attempt in creating only. An attempt that was
// dispatched can still collect its result for accounting, and its pod has the finalizer.
func TestStopLeavesCleanupTimeOfOtherAttemptStates(t *testing.T) {
	for _, state := range []string{"intent", "ready", "executing", "result"} {
		t.Run(state, func(t *testing.T) {
			s, _, a, in := kubernetesAttempt(t, nil)
			ctx := context.Background()
			if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
				t.Fatal(pr, e)
			}
			if _, e := s.pool.Exec(ctx, `INSERT INTO runtime_cleanup_schedule(org,run,agent,decision,next_at) SELECT org,run,agent,decision,now()+interval '1 hour' FROM runtime_attempts ON CONFLICT(org,run,agent,decision) DO UPDATE SET next_at=EXCLUDED.next_at`); e != nil {
				t.Fatal(e)
			}
			if _, e := s.pool.Exec(ctx, `UPDATE runtime_attempts SET state=$1`, state); e != nil {
				t.Fatal(e)
			}
			if e := s.BlockActivation(ctx, a, "progression_failed"); e != nil {
				t.Fatal(e)
			}
			if _, e := s.Accept(ctx, a.Scope, core.Command{OperationID: "stop", IdempotencyKey: "stop", ExpectedRevision: 1, Kind: core.CommandCancel, Payload: []byte(`{}`)}); e != nil {
				t.Fatal(e)
			}
			var later bool
			if e := s.pool.QueryRow(ctx, `SELECT next_at>now()+interval '50 minutes' FROM runtime_cleanup_schedule`).Scan(&later); e != nil || !later {
				t.Fatal("the stop changed the cleanup time", later, e)
			}
		})
	}
	// A block of one agent leaves an attempt in creating of another agent. A block and a cancel in one run leave
	// an attempt in creating of another run. A copy of the attempt row stands for the other attempt.
	for _, c := range []string{"other agent", "other run"} {
		t.Run(c, func(t *testing.T) {
			s, _, a, in := kubernetesAttempt(t, nil)
			ctx := context.Background()
			if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
				t.Fatal(pr, e)
			}
			other, agent := a.Scope, "b"
			if c == "other run" {
				other.ExperimentID, agent = "run2", a.AgentID
				if _, e := s.Create(ctx, other, core.Budget{}); e != nil {
					t.Fatal(e)
				}
			}
			registerScript(t, s, other, agent, program.Script{Version: "scripted/v1", CopyEvent: true})
			for _, sql := range []string{
				`INSERT INTO runtime_attempts(org,run,agent,decision,cursor,attempt,input,placement,object) SELECT org,'` + other.ExperimentID + `','` + agent + `',decision,cursor,attempt||'-copy',input,placement,object FROM runtime_attempts`,
				`UPDATE runtime_attempts SET state='creating'`,
				`INSERT INTO runtime_cleanup_schedule(org,run,agent,decision,next_at) SELECT org,run,agent,decision,now()+interval '1 hour' FROM runtime_attempts ON CONFLICT(org,run,agent,decision) DO UPDATE SET next_at=EXCLUDED.next_at`,
			} {
				if _, e := s.pool.Exec(ctx, sql); e != nil {
					t.Fatal(e)
				}
			}
			if e := s.BlockActivation(ctx, a, "progression_failed"); e != nil {
				t.Fatal(e)
			}
			if c == "other run" {
				if _, e := s.Accept(ctx, a.Scope, core.Command{OperationID: "stop", IdempotencyKey: "stop", ExpectedRevision: 1, Kind: core.CommandCancel, Payload: []byte(`{}`)}); e != nil {
					t.Fatal(e)
				}
			}
			var due, later bool
			if e := s.pool.QueryRow(ctx, `SELECT (SELECT next_at<=now() FROM runtime_cleanup_schedule WHERE run=$1 AND agent=$2),(SELECT next_at>now()+interval '50 minutes' FROM runtime_cleanup_schedule WHERE run=$3 AND agent=$4)`, a.Scope.ExperimentID, a.AgentID, other.ExperimentID, agent).Scan(&due, &later); e != nil || !due {
				t.Fatal("control: the stop did not make the attempt of its agent due", due, e)
			}
			if !later {
				t.Fatalf("the stop of agent %s in %s changed the cleanup time of agent %s in %s", a.AgentID, a.Scope.ExperimentID, agent, other.ExperimentID)
			}
		})
	}
}

// The finalizer PATCH took effect and its reply was lost. The saved object is pending, with the phase
// finalizer_dispatched. After a cancel, the cleanup through the store saver must end as confirmed and must
// release the physical allocation. That holds for a container that runs and for one that stopped before.
func TestCleanupAfterLostFinalizerReplyConfirmsThroughStore(t *testing.T) {
	for _, c := range []string{"running container", "terminated container"} {
		t.Run(c, func(t *testing.T) {
			s, f, a, in := kubernetesAttempt(t, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			f.LosePatch = true
			if _, pr, e := s.RemoteStepProgress(ctx, a, in); e != nil || pr.State == runtimewire.Completed {
				t.Fatal("expected reply loss", pr, e)
			}
			r, e := s.readAttempt(ctx, in.Scope, "a", in.DecisionID)
			if e != nil || r.State != "creating" || !strings.Contains(string(r.Object), `finalizer_dispatched`) {
				t.Fatal("precondition: attempt in creating with the phase finalizer_dispatched", r.State, e)
			}
			if _, e = s.Accept(ctx, a.Scope, core.Command{OperationID: "stop", IdempotencyKey: "stop", ExpectedRevision: 1, Kind: core.CommandCancel, Payload: []byte(`{}`)}); e != nil {
				t.Fatal(e)
			}
			if c == "terminated container" {
				f.Mu.Lock()
				for key, o := range f.Objects {
					if strings.HasPrefix(key, "pods/") {
						o["status"].(map[string]any)["containerStatuses"].([]any)[0].(map[string]any)["state"] = map[string]any{"terminated": map[string]any{"finishedAt": time.Now().UTC().Format(time.RFC3339Nano)}}
					}
				}
				f.Mu.Unlock()
			}
			// The passes keep their interval of 10 s. The test makes each one due.
			e = runtimewire.ErrUnknown
			passes := 0
			for passes < 16 && e != nil {
				passes++
				if _, e = s.pool.Exec(ctx, `UPDATE runtime_cleanup_schedule SET next_at=now()-interval '1 second'`); e != nil {
					t.Fatal(e)
				}
				e = s.DrainRuntimeCleanup(ctx)
			}
			f.Mu.Lock()
			executes, left, patches := f.Executes, len(f.Objects), f.AddPatches
			f.Mu.Unlock()
			var cleanup string
			var held bool
			if qe := s.pool.QueryRow(ctx, `SELECT a.cleanup,NOT a.released FROM runtime_attempts a`).Scan(&cleanup, &held); qe != nil {
				t.Fatal(qe)
			}
			if e != nil || cleanup != "confirmed" || held || left != 0 {
				t.Fatalf("the cleanup did not confirm through the store: passes=%d error=%v cleanup=%s held=%v objects=%d", passes, e, cleanup, held, left)
			}
			if executes != 0 || patches != 1 {
				t.Fatal("an execute or a new finalizer PATCH went out", executes, patches)
			}
		})
	}
}
