package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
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

func recoveryHTTP(s *Store) *httpapiTestClient {
	return &httpapiTestClient{s: s}
}

type httpapiTestClient struct{ s *Store }

func (c *httpapiTestClient) post(t *testing.T, token string, q recovery.Command, want int) []byte {
	t.Helper()
	raw, _ := json.Marshal(q)
	h := httpapi.NewHandler(c.s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"operator": {Subject: "server-operator", PlatformOperator: true}, "tenant": {Subject: "tenant-admin", OrganizationID: "o", Role: httpapi.Admin}}))
	r := httptest.NewRequest("POST", "/v1/platform/recovery/commands", strings.NewReader(string(raw)))
	r.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != want {
		t.Fatalf("recovery HTTP %d want %d: %s", w.Code, want, w.Body.String())
	}
	return w.Body.Bytes()
}
func recoveryProof(ref, kind string, k core.Scope, attempt, state, digest string) recovery.Evidence {
	return recovery.Evidence{Generation: 1, Reference: ref, Kind: kind, Issuer: "fixture-deployment-operator", Source: "local-protocol-fixture/independent-witness", Digest: digest, Deployment: "local-fixture", Epoch: 1, Scope: k, Attempt: attempt, State: state, AuthorityIDs: []string{"fixture-original-authority"}, Coverage: []string{"database_writers", "temporal_workers", "runtime_create", "runner_execute", "gateway_invoke", "model_count", "model_new", "surviving_calls"}, ExpiresAt: time.Now().Add(time.Hour)}
}

// Positive verified-procedure control beside forged/tenant evidence denials.
// No real external fencing is asserted: this is an isolated PG/API protocol test.
func TestRecoveryUndispatchedReleaseAuthenticatedIdempotent(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "o", ExperimentID: "repair"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 10}); e != nil {
		t.Fatal(e)
	}
	payload := []byte("original-effect")
	if _, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: "original", ExpectedRevision: 1, Maximum: core.Budget{Micros: 7}, Payload: payload}); e != nil {
		t.Fatal(e)
	}
	activation := fixtureActivation()
	activation.Evidence = []recovery.Evidence{recoveryProof("fence-original", "never_dispatched", k, "original", "reserved", program.Digest(payload))}
	if e := s.ConfigureRecovery(ctx, activation); e != nil {
		t.Fatal(e)
	}
	c := recovery.Command{OperationID: "repair", IdempotencyKey: "repair", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "release_undispatched", Reason: "original dispatcher independently fenced; no submission", EvidenceReference: "fence-original", Scope: k, Attempt: "original", ExpectedState: "reserved"}
	api := recoveryHTTP(s)
	api.post(t, "tenant", c, 403)
	forged := c
	forged.EvidenceReference = "forged"
	api.post(t, "operator", forged, 403)
	first := api.post(t, "operator", c, 202)
	second := api.post(t, "operator", c, 202)
	if string(first) != string(second) {
		t.Fatal("lost successful reply changed receipt")
	}
	c.Reason = "conflicting retry"
	api.post(t, "operator", c, 409)
	x, e := s.Get(ctx, k)
	if e != nil || x.Reserved.Micros != 0 || x.Used.Micros != 0 {
		t.Fatalf("independent budget witness %+v %v", x, e)
	}
	effect, e := s.GetEffect(ctx, k, "original")
	if e != nil || effect.State != core.Failed {
		t.Fatalf("original effect witness %+v %v", effect, e)
	}
}

func TestRecoveryRearmOriginalFiniteBudget(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := &runtimeProvider{t: t, s: s, live: true}
	cfg := testRuntimeConfig(p)
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "rearm"}
	in := physicalInput(t, s, k, "a", cfg)
	r, e := s.admitRuntime(ctx, in, cfg)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE runtime_cleanup_schedule SET attempts=16,next_at=clock_timestamp() WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	proof := recoveryProof("repair-original", "repair", k, r.Attempt, r.State, program.Digest(r.Input))
	proof.Agent = "a"
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e = s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	c := recovery.Command{OperationID: "rearm", IdempotencyKey: "rearm", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "runtime_rearm", Reason: "original lookup only", EvidenceReference: proof.Reference, Scope: k, Agent: "a", ID: in.DecisionID, Attempt: r.Attempt, ExpectedState: r.State, Allowance: 1}
	api := recoveryHTTP(s)
	first := api.post(t, "operator", c, 202)
	if string(first) != string(api.post(t, "operator", c, 202)) {
		t.Fatal("duplicate allowance receipt")
	}
	_ = s.DrainRuntimeCleanup(ctx)
	if e = s.DrainRuntimeCleanup(ctx); !errors.Is(e, core.ErrNotFound) {
		t.Fatalf("finite rearm kept running: %v", e)
	}
	var attempts, allowance int
	if e = s.pool.QueryRow(ctx, `SELECT attempts,manual_allowance FROM runtime_cleanup_schedule WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&attempts, &allowance); e != nil || attempts != 17 || allowance != 1 || p.creates != 0 {
		t.Fatalf("schedule witness %d/%d creates%d %v", attempts, allowance, p.creates, e)
	}
	// Consume the remaining lifetime grants on this original attempt, never
	// resetting allowance/identity. Due-time adjustment avoids retry sleeps.
	assertView := func(action string) {
		t.Helper()
		views, err := s.AttemptMetadata(ctx, k, "a", "runtime", in.DecisionID, 1, "")
		if err != nil || len(views) != 1 || views[0]["next_action"] != action || views[0]["attempt_id"] != r.Attempt || views[0]["settlement_kind"] != "unknown" || views[0]["held_exposure"].(map[string]int64)["micros"] == 0 {
			t.Fatalf("original runtime guidance/liability %+v %v", views, err)
		}
	}
	assertView("operator_rearm_original_cleanup")
	for i, grant := range []int{4, 4, 4, 3} {
		c.OperationID = fmt.Sprintf("runtime-more-%d", i)
		c.IdempotencyKey = c.OperationID
		c.Allowance = grant
		api.post(t, "operator", c, 202)
	}
	assertView("reconcile_original_cleanup")
	for attempts = 17; attempts < 32; attempts++ {
		if _, e = s.pool.Exec(ctx, `UPDATE runtime_cleanup_schedule SET next_at=clock_timestamp() WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID); e != nil {
			t.Fatal(e)
		}
		_ = s.DrainRuntimeCleanup(ctx)
	}
	assertView("held_manual_budget_exhausted")
	c.OperationID = "runtime-exhausted"
	c.IdempotencyKey = c.OperationID
	c.Allowance = 1
	api.post(t, "operator", c, 429)
	if e = s.DrainRuntimeCleanup(ctx); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("exhausted cleanup ran", e)
	}
	if e = s.pool.QueryRow(ctx, `SELECT attempts,manual_allowance FROM runtime_cleanup_schedule WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&attempts, &allowance); e != nil || attempts != 32 || allowance != 16 || p.creates != 0 {
		t.Fatalf("runtime cap %d/%d creates%d %v", attempts, allowance, p.creates, e)
	}

}

func TestRecoverySettlementUsesOriginalAdapterReceipt(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	p := &runtimeProvider{t: t, s: s, live: true}
	cfg := testRuntimeConfig(p)
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "settlement"}
	act, in := recoveryProgressInput(t, s, k, "a", cfg)
	if _, pr, e := runtimeStepToEnd(ctx, s, act, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	// Independent SQL fault after authenticated provider observation was persisted.
	if _, e := s.pool.Exec(ctx, `ALTER TABLE effects ADD CONSTRAINT block_settlement CHECK(state <> 'succeeded')`); e != nil {
		t.Fatal(e)
	}
	p.live = false
	if e := s.ReconcileRuntimeCleanup(ctx, k, "a", in.DecisionID); e == nil {
		t.Fatal("settlement fault did not fire")
	}
	if _, e := s.pool.Exec(ctx, `ALTER TABLE effects DROP CONSTRAINT block_settlement`); e != nil {
		t.Fatal(e)
	}
	r, e := s.readAttempt(ctx, k, "a", in.DecisionID)
	if e != nil {
		t.Fatal(e)
	}
	var receipt []byte
	if e = s.pool.QueryRow(ctx, `SELECT cleanup_receipt FROM runtime_attempts WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&receipt); e != nil {
		t.Fatal(e)
	}
	proof := recoveryProof("adapter-receipt", "adapter_result", k, r.Attempt, r.State, program.Digest(receipt))
	proof.Agent = "a"
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e = s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	c := recovery.Command{OperationID: "settle", IdempotencyKey: "settle", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "runtime_settle", Reason: "commit already validated original observation", EvidenceReference: proof.Reference, Scope: k, Agent: "a", ID: in.DecisionID, Attempt: r.Attempt, ExpectedState: r.State}
	api := recoveryHTTP(s)
	api.post(t, "operator", c, 202)
	api.post(t, "operator", c, 202)
	x, e := s.Get(ctx, k)
	if e != nil || x.Reserved.Micros != 0 || x.Used.Micros != 3 || p.creates != 1 || p.launch.calls != 1 {
		t.Fatalf("verified original settlement witness %+v creates%d executes%d err%v", x, p.creates, p.launch.calls, e)
	}
}

func TestRecoveryAttemptInspectionShowsSafeNextAction(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := &runtimeProvider{t: t, s: s, live: true}
	cfg := testRuntimeConfig(p)
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "inspection"}
	act, in := recoveryProgressInput(t, s, k, "a", cfg)
	if _, pr, e := runtimeStepToEnd(ctx, s, act, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	if _, e := s.pool.Exec(ctx, `UPDATE runtime_cleanup_schedule SET attempts=16 WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	if _, e := s.pool.Exec(ctx, `UPDATE recovery_authority SET held=true WHERE singleton`); e != nil {
		t.Fatal(e)
	}
	items, e := s.AttemptMetadata(ctx, k, "a", "runtime", in.DecisionID, 1, "")
	if e != nil || len(items) != 1 {
		t.Fatal(items, e)
	}
	v := items[0]
	if v["recovery_held"] != true || v["next_action"] != "operator_rearm_original_cleanup" || v["observed_at"] == nil || v["provider_identity"] == nil {
		t.Fatalf("missing safe bounded projection: %+v", v)
	}
	b, _ := json.Marshal(v)
	for _, secret := range []string{"RunnerURL", "Credential", "ProviderState", "http://"} {
		if strings.Contains(string(b), secret) {
			t.Fatalf("private transport %s", secret)
		}
	}
}

func TestRecoveryEvidenceExpiryForeignAndDispatchRace(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "o", ExperimentID: "race"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 10}); e != nil {
		t.Fatal(e)
	}
	payload := []byte("scoped-original")
	if _, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: "effect", ExpectedRevision: 1, Maximum: core.Budget{Micros: 7}, Payload: payload}); e != nil {
		t.Fatal(e)
	}
	proof := recoveryProof("proof", "never_dispatched", k, "effect", "reserved", program.Digest(payload))
	c := recovery.Command{OperationID: "release", IdempotencyKey: "release", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "release_undispatched", Reason: "independently fenced original", EvidenceReference: proof.Reference, Scope: k, Attempt: "effect", ExpectedState: "reserved"}
	api := recoveryHTTP(s)
	for _, variant := range []string{"expired", "foreign", "incomplete"} {
		invalid := proof
		switch variant {
		case "expired":
			// The store compares the expiry with clock_timestamp() of Postgres, so the cutoff comes from that clock.
			// The process clock can differ: after a Mac sleep the clock of the Docker VM lags until its next time sync.
			var dbNow time.Time
			if e := s.pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&dbNow); e != nil {
				t.Fatal(e)
			}
			invalid.ExpiresAt = dbNow.Add(-time.Second)
		case "foreign":
			invalid.Scope.OrganizationID = "foreign"
		case "incomplete":
			invalid.Coverage = []string{"database_writers"}
		}
		a := fixtureActivation()
		a.Evidence = []recovery.Evidence{invalid}
		if e := s.ConfigureRecovery(ctx, a); e != nil {
			t.Fatal(e)
		}
		api.post(t, "operator", c, 403)
	}
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e := s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	stale := c
	stale.ExpectedEpoch = 2
	api.post(t, "operator", stale, 409)
	start := make(chan struct{})
	repaired := make(chan error, 1)
	dispatched := make(chan error, 1)
	go func() { <-start; _, e := s.ChangeRecovery(ctx, "server-operator", c); repaired <- e }()
	go func() { <-start; dispatched <- s.Dispatch(ctx, k, "effect", 1) }()
	close(start)
	rerr, derr := <-repaired, <-dispatched
	v, e := s.GetEffect(ctx, k, "effect")
	if e != nil {
		t.Fatal(e)
	}
	x, e := s.Get(ctx, k)
	if e != nil {
		t.Fatal(e)
	}
	switch v.State {
	case core.Failed:
		if rerr != nil || !errors.Is(derr, core.ErrConflict) || x.Reserved.Micros != 0 {
			t.Fatal(v, x, rerr, derr)
		}
	case core.Dispatched:
		if derr != nil || !errors.Is(rerr, core.ErrConflict) || x.Reserved.Micros != 7 {
			t.Fatal(v, x, rerr, derr)
		}
	default:
		t.Fatal("race lost ownership", v)
	}
}

func TestRecoveryStaleClearCannotUndoNewerHold(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	proof := recoveryProof("old-clear", "fence", core.Scope{}, "", "", program.Digest([]byte("independent-old-fences")))
	proof.Generation = 1
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e := s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	hold := recovery.Command{OperationID: "new-hold", IdempotencyKey: "new-hold", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "hold", Reason: "newly discovered surviving authority"}
	api := recoveryHTTP(s)
	api.post(t, "operator", hold, 202)
	stale := recovery.Command{OperationID: "stale-clear", IdempotencyKey: "stale-clear", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "clear", Reason: "stale clearance prepared earlier", EvidenceReference: proof.Reference}
	api.post(t, "operator", stale, 409)
	state, e := s.RecoveryState(ctx)
	if e != nil || !state.Held {
		t.Fatalf("stale clear removed new hold: %+v %v", state, e)
	}
	proof.Generation = 2
	proof.Reference = "current-clear"
	a.Evidence = []recovery.Evidence{proof}
	if e = s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	stale.OperationID = "current-clear"
	stale.IdempotencyKey = "current-clear"
	stale.ExpectedGeneration = 2
	stale.EvidenceReference = proof.Reference
	api.post(t, "operator", stale, 202)
	state, e = s.RecoveryState(ctx)
	if e != nil || state.Held || state.Generation != 3 {
		t.Fatalf("fresh clearance positive control: %+v %v", state, e)
	}
}

func TestRecoveryModelKnownOriginalRearmHasLifetimeCap(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	q := modelRequest(t, s)
	wire := &modelWitness{status: "queued"}
	adapter := modelAdapter(t, s, wire)
	if _, e := adapter.InvokeProgress(ctx, q); e != nil {
		t.Fatal(e)
	}
	var raw []byte
	var state, id string
	if e := s.pool.QueryRow(ctx, `SELECT request,state,provider_id FROM model_operations WHERE operation=$1`, q.Key).Scan(&raw, &state, &id); e != nil || id == "" {
		t.Fatal(state, id, e)
	}
	if _, e := s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET attempts=16,next_at=clock_timestamp() WHERE operation=$1`, q.Key); e != nil {
		t.Fatal(e)
	}
	views, e := s.AttemptMetadata(ctx, q.Scope, q.Agent, "gateway", q.Action, 1, "")
	if e != nil || len(views) != 1 || views[0]["next_action"] != "operator_rearm_original_accounting" {
		t.Fatalf("earlier rearm %+v %v", views, e)
	}

	proof := recoveryProof("known-model", "repair", q.Scope, q.Key, state, program.Digest(raw))
	proof.Agent = q.Agent
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e := s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	c := recovery.Command{OperationID: "rearm-0", IdempotencyKey: "rearm-0", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "model_rearm", Reason: "original response lookup", EvidenceReference: proof.Reference, Scope: q.Scope, Agent: q.Agent, Attempt: q.Key, ExpectedState: state, Allowance: 4}
	api := recoveryHTTP(s)
	for i := 0; i < 4; i++ {
		c.OperationID = fmt.Sprintf("rearm-%d", i)
		c.IdempotencyKey = c.OperationID
		api.post(t, "operator", c, 202)
	}
	c.OperationID = "exhausted"
	c.IdempotencyKey = c.OperationID
	c.Allowance = 1
	api.post(t, "operator", c, 429)
	if e := s.DrainModelAccounting(ctx); e != nil && !errors.Is(e, runtimewire.ErrUnknown) {
		t.Fatal(e)
	}
	var attempts, allowance int
	if e := s.pool.QueryRow(ctx, `SELECT attempts,manual_allowance FROM model_reconcile_schedule WHERE operation=$1`, q.Key).Scan(&attempts, &allowance); e != nil || attempts != 17 || allowance != 16 {
		t.Fatalf("bounded model schedule %d/%d %v", attempts, allowance, e)
	}
	views, e = s.AttemptMetadata(ctx, q.Scope, q.Agent, "gateway", q.Action, 10, "")
	if e != nil || len(views) != 1 || views[0]["target_id"] != "model" || views[0]["provider_id"] != id || views[0]["accounting_attempts"] != float64(17) {
		t.Fatalf("model recovery inspection %+v %v", views, e)
	}
	if views[0]["next_action"] != "reconcile_original_accounting" {
		t.Fatal("unused manual allowance held", views)
	}
	for attempts = 17; attempts < 32; attempts++ {
		if _, e = s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET next_at=clock_timestamp() WHERE operation=$1`, q.Key); e != nil {
			t.Fatal(e)
		}
		if e = s.DrainModelAccounting(ctx); e != nil && !errors.Is(e, runtimewire.ErrUnknown) {
			t.Fatal(e)
		}
	}
	views, e = s.AttemptMetadata(ctx, q.Scope, q.Agent, "gateway", q.Action, 1, "")
	if e != nil || len(views) != 1 || views[0]["next_action"] != "held_manual_budget_exhausted" || views[0]["provider_id"] != id || views[0]["accounting_attempts"] != float64(32) || views[0]["held_exposure"].(map[string]int64)["micros"] == 0 || views[0]["billing_final"] != false {
		t.Fatalf("exhausted model/liability %+v %v", views, e)
	}
	c.OperationID = "exhausted-after-drain"
	c.IdempotencyKey = c.OperationID
	api.post(t, "operator", c, 429)
	if e = s.DrainModelAccounting(ctx); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("exhausted accounting ran", e)
	}
	if e = s.pool.QueryRow(ctx, `SELECT attempts,manual_allowance FROM model_reconcile_schedule WHERE operation=$1`, q.Key).Scan(&attempts, &allowance); e != nil || attempts != 32 || allowance != 16 {
		t.Fatalf("model cap %d/%d %v", attempts, allowance, e)
	}

	for _, call := range wire.operations[2:] {
		if call == "create" {
			t.Fatalf("rearm issued new paid call: %v", wire.operations)
		}
	}
}

// Inject the sealed boundary around an unresolved original identity, as can be
// encountered during legacy restore. This is a guard/byte-preservation test,
// not a claim that normal retention permits unresolved evidence to close.
func TestRecoverySealedRepairPreservesOriginalBytes(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := &runtimeProvider{t: t, s: s, live: true}
	cfg := testRuntimeConfig(p)
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "sealed-repair"}
	in := physicalInput(t, s, k, "a", cfg)
	r, e := s.admitRuntime(ctx, in, cfg)
	if e != nil {
		t.Fatal(e)
	}
	proof := recoveryProof("sealed-proof", "repair", k, r.Attempt, r.State, program.Digest(r.Input))
	proof.Agent = "a"
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e = s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	var before, after string
	snapshot := `SELECT row_to_json(r)::text||row_to_json(e)::text FROM runtime_attempts r JOIN effects e ON e.org=r.org AND e.run=r.run AND e.operation=r.attempt WHERE r.org=$1 AND r.run=$2`
	if e = s.pool.QueryRow(ctx, snapshot, k.OrganizationID, k.ExperimentID).Scan(&before); e != nil {
		t.Fatal(e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE experiments SET retention_phase='closed' WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	c := recovery.Command{OperationID: "sealed", IdempotencyKey: "sealed", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "runtime_rearm", Reason: "must stay held", EvidenceReference: proof.Reference, Scope: k, Agent: "a", ID: in.DecisionID, Attempt: r.Attempt, ExpectedState: r.State, Allowance: 1}
	recoveryHTTP(s).post(t, "operator", c, 403)
	if e = s.pool.QueryRow(ctx, snapshot, k.OrganizationID, k.ExperimentID).Scan(&after); e != nil || before != after {
		t.Fatal("sealed evidence rewritten", e)
	}
	var count int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM recovery_commands WHERE operation='sealed'`).Scan(&count); e != nil || count != 0 {
		t.Fatal(count, e)
	}
}
func TestRecoveryMissingModelIdentityCannotRearm(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	q := modelRequest(t, s)
	wire := &modelWitness{fail: "lost"}
	adapter := modelAdapter(t, s, wire)
	if _, e := adapter.InvokeProgress(ctx, q); e != nil {
		t.Fatal(e)
	}
	var raw []byte
	var state, id string
	if e := s.pool.QueryRow(ctx, `SELECT request,state,provider_id FROM model_operations WHERE operation=$1`, q.Key).Scan(&raw, &state, &id); e != nil || id != "" {
		t.Fatal(id, e)
	}
	proof := recoveryProof("missing-model", "repair", q.Scope, q.Key, state, program.Digest(raw))
	proof.Agent = q.Agent
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e := s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	c := recovery.Command{OperationID: "missing", IdempotencyKey: "missing", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "model_reconcile", Reason: "missing identity stays unsupported", EvidenceReference: proof.Reference, Scope: q.Scope, Agent: q.Agent, Attempt: q.Key, ExpectedState: state, Allowance: 1}
	recoveryHTTP(s).post(t, "operator", c, 403)
	if len(wire.operations) != 2 {
		t.Fatalf("extra Count/New: %v", wire.operations)
	}
	v, e := s.Get(ctx, q.Scope)
	if e != nil || v.Reserved.Micros == 0 {
		t.Fatal("lost liability", v, e)
	}
	views, e := s.AttemptMetadata(ctx, q.Scope, q.Agent, "gateway", q.Action, 10, "")
	if e != nil || len(views) != 1 || views[0]["next_action"] != "held_missing_provider_id" {
		t.Fatal(views, e)
	}
}

// settleMaximumCommand binds protected proofs for the model operation of q. It
// returns the command model_settle_maximum that refers to the proof
// maximum_liability. The other proofs are faults: repair has the kind of
// model_rearm, stale-digest has the digest of other bytes, and other-agent names
// the agent b.
func settleMaximumCommand(t *testing.T, s *Store, q runtimewire.GatewayRequest) recovery.Command {
	t.Helper()
	ctx := context.Background()
	var raw []byte
	if e := s.pool.QueryRow(ctx, `SELECT request FROM model_operations WHERE operation=$1`, q.Key).Scan(&raw); e != nil {
		t.Fatal(e)
	}
	a := fixtureActivation()
	for _, ref := range []string{"maximum_liability", "repair", "stale-digest", "other-agent"} {
		kind, digest, agent := "maximum_liability", program.Digest(raw), q.Agent
		switch ref {
		case "repair":
			kind = "repair"
		case "stale-digest":
			digest = program.Digest([]byte("another request"))
		case "other-agent":
			agent = "b"
		}
		proof := recoveryProof(ref, kind, q.Scope, q.Key, "dispatched", digest)
		proof.Agent = agent
		a.Evidence = append(a.Evidence, proof)
	}
	if e := s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	return recovery.Command{OperationID: "settle", IdempotencyKey: "settle", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "model_settle_maximum", Reason: "no provider ID after all lookups", EvidenceReference: "maximum_liability", Scope: q.Scope, Agent: q.Agent, Attempt: q.Key, ExpectedState: "dispatched"}
}

// Intent: an operator can end a model operation that has no provider ID, and its run
// can then close for retention. The liability stays recorded at the full reservation.
// Preconditions: OpenRouter refused the one POST with 402 and no generation ID. The
// deadline is over and the 16 automatic lookups ended with no result.
// Action: the protected command model_settle_maximum, then its exact retry.
// Witness: the HTTP request record, the model ledger, the run budget, the effect and
// the gateway attempt projection.
// Invariant: one POST and no lookup. The cost is never zero, and nothing stays held.
// Deadline: the request deadline of 900 ms. Cleanup: the isolated test schema.
// Verdict: the close is refused before the command and accepted after it.
func TestRecoveryModelMissingIDSettlesTheReservedMaximum(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	q := routerDeadline(t, s, modelRequest(t, s), 900*time.Millisecond)
	f := &routerHTTP{fail: "402", noID: true}
	if p, e := routerAdapter(t, s, f).InvokeProgress(ctx, q); e != nil || p.Progress.State != runtimewire.Unknown {
		t.Fatal(p, e)
	}
	c := settleMaximumCommand(t, s, q)
	time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
	for i := 0; i < 17; i++ {
		if _, e := s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET next_at=now()`); e != nil {
			t.Fatal(e)
		}
		e := s.DrainModelAccounting(ctx)
		if i < 16 && !errors.Is(e, runtimewire.ErrUnknown) || i == 16 && !errors.Is(e, core.ErrNotFound) {
			t.Fatal(i, e)
		}
	}
	fenceRetention(t, s, q.Scope)
	claim, e := s.ClaimActivation(ctx, s.cell, s.generation, "test", time.Minute)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.AckActivation(ctx, claim); e != nil {
		t.Fatal(e)
	}
	if next, e := s.NextInput(ctx, claim.Activation); e != nil || !next.Closed {
		t.Fatal(next, e)
	}
	if _, e = s.Accept(ctx, q.Scope, retentionCommand("close_for_retention", 2)); !errors.Is(e, core.ErrDenied) {
		t.Fatal("a held model operation did not block the close:", e)
	}
	view := func() map[string]any {
		t.Helper()
		views, e := s.AttemptMetadata(ctx, q.Scope, q.Agent, "gateway", q.Action, 1, "")
		if e != nil || len(views) != 1 {
			t.Fatal(views, e)
		}
		return views[0]
	}
	if v := view(); v["next_action"] != "operator_settle_reserved_maximum" || v["provider_id"] != "" || v["held_exposure"].(map[string]int64)["micros"] != q.Proposal.Maximum.Micros {
		t.Fatalf("held projection %+v", v)
	}

	api := recoveryHTTP(s)
	first := api.post(t, "operator", c, 202)
	if string(first) != string(api.post(t, "operator", c, 202)) {
		t.Fatal("the exact retry changed the receipt")
	}
	var receipt recovery.Receipt
	if e = json.Unmarshal(first, &receipt); e != nil || receipt.State != "completed" || receipt.Action != "model_settle_maximum" || receipt.Actor != "server-operator" {
		t.Fatal(string(first), e)
	}
	// The reservation is 261 input tokens, 2,048 output tokens and 3,890 micro-USD,
	// as TestOpenRouterNoGenerationIDHoldsAndNeverRepeats shows.
	want := core.Budget{Tokens: 2309, Micros: 3890}
	w := routerWitness(t, s)
	var usedInput, usedOutput int64
	if e = s.pool.QueryRow(ctx, `SELECT used_input,used_output FROM model_run_usage`).Scan(&usedInput, &usedOutput); e != nil {
		t.Fatal(e)
	}
	if w.State != "terminal" || w.ProviderID != "" || w.Disposition != "model_reserved_maximum" || w.HeldInput != 0 || w.HeldOutput != 0 || w.HeldMicros != 0 || w.Used != 3890 || usedInput != 261 || usedOutput != 2048 || w.Unknown != 0 {
		t.Fatalf("model ledger %+v used %d/%d", w, usedInput, usedOutput)
	}
	if x, e := s.Get(ctx, q.Scope); e != nil || x.Reserved != (core.Budget{}) || x.Used != want {
		t.Fatal("run budget", x, e)
	}
	if effect, e := s.GetEffect(ctx, q.Scope, q.Key); e != nil || effect.State != core.Succeeded || effect.Actual != want {
		t.Fatal("effect", effect, e)
	}
	v := view()
	settled := v["settled_usage"].(map[string]int64)
	if v["next_action"] != "none" || v["settlement_kind"] != "model_reserved_maximum" || v["billing_final"] != false || v["held_exposure"].(map[string]int64)["micros"] != 0 || settled["micros"] != want.Micros || settled["tokens"] != want.Tokens || v["result_present"] != true {
		t.Fatalf("settled projection %+v", v)
	}
	if f.seen() != "POST /api/v1/chat/completions" {
		t.Fatal(f.seen())
	}
	if _, e = s.Accept(ctx, q.Scope, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal("the settled run did not close:", e)
	}
	if x, e := s.Get(ctx, q.Scope); e != nil || x.Reserved != (core.Budget{}) || x.Used != want {
		t.Fatal("budget after the close", x, e)
	}
	c.Reason = "a changed body"
	api.post(t, "operator", c, 409)
}

// Intent: the settlement applies only to a model operation with no provider ID, after
// its deadline and its automatic lookups, and only with its own exact proof.
// Fault: a provider ID, a command before the deadline, lookups not used, a repair
// proof, a second command after the settlement, a proof of other request bytes, a
// proof and a command for another agent, an allowance, and a decision ID.
// Witness: the HTTP status, the request record, the model ledger and the command table.
// Verdict: each refusal sends no request, changes no ledger row and stores no command.
func TestRecoveryModelSettleMaximumRefusals(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
	}{{"provider ID", 403}, {"before the deadline", 403}, {"lookups not used", 403}, {"repair proof", 403}, {"already terminal", 403}, {"stale digest", 409}, {"other agent", 409}, {"allowance", 400}, {"decision ID", 400}} {
		name := tc.name
		t.Run(name, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			after, attempts := 900*time.Millisecond, 16
			f := &routerHTTP{fail: "402", noID: true}
			switch name {
			case "provider ID":
				f = &routerHTTP{fail: "500"}
			case "before the deadline":
				after = time.Minute
			case "lookups not used":
				attempts = 15
			}
			q := routerDeadline(t, s, modelRequest(t, s), after)
			if p, e := routerAdapter(t, s, f).InvokeProgress(ctx, q); e != nil || p.Progress.State == runtimewire.Completed {
				t.Fatal(p, e)
			}
			c := settleMaximumCommand(t, s, q)
			if after < time.Minute {
				time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
			}
			if _, e := s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET attempts=$1`, attempts); e != nil {
				t.Fatal(e)
			}
			api := recoveryHTTP(s)
			wantState, wantHeld := "dispatched", int64(3890)
			switch name {
			case "repair proof":
				c.EvidenceReference = "repair"
			case "already terminal":
				api.post(t, "operator", c, 202)
				c.OperationID, c.IdempotencyKey = "again", "again"
				wantState, wantHeld = "terminal", 0
			case "stale digest":
				c.EvidenceReference = "stale-digest"
			case "other agent":
				c.EvidenceReference, c.Agent = "other-agent", "b"
			case "allowance":
				c.Allowance = 1
			case "decision ID":
				c.ID = "decision"
			}
			api.post(t, "operator", c, tc.status)
			if f.seen() != "POST /api/v1/chat/completions" {
				t.Fatal(f.seen())
			}
			if w := routerWitness(t, s); w.State != wantState || w.HeldMicros != wantHeld || w.Used != 3890-wantHeld {
				t.Fatalf("ledger changed %+v", w)
			}
			var stored int
			if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM recovery_commands WHERE operation=$1`, c.OperationID).Scan(&stored); e != nil || stored != 0 {
				t.Fatal("refused command stored", stored, e)
			}
		})
	}
}

// Intent: the settlement of the generation never releases the separate count liability.
// Fault: the counted protocol fixture loses its create reply, so no provider ID exists.
// Witness: the count effect and the run budget.
// Verdict: the generation part is settled, and the count allowance stays held.
func TestRecoveryModelSettleMaximumKeepsTheCountHeld(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	q := routerDeadline(t, s, modelRequest(t, s), 900*time.Millisecond)
	if _, e := modelAdapter(t, s, &modelWitness{fail: "lost"}).InvokeProgress(ctx, q); e != nil {
		t.Fatal(e)
	}
	c := settleMaximumCommand(t, s, q)
	time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
	if _, e := s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET attempts=16`); e != nil {
		t.Fatal(e)
	}
	recoveryHTTP(s).post(t, "operator", c, 202)
	count, e := s.GetEffect(ctx, q.Scope, q.Key+"-count")
	if e != nil || count.State != core.Unknown {
		t.Fatal("count liability released", count, e)
	}
	x, e := s.Get(ctx, q.Scope)
	if e != nil || x.Reserved.Micros != 10 || x.Used.Micros == 0 {
		t.Fatal("run budget", x, e)
	}
	var held int64
	if e = s.pool.QueryRow(ctx, `SELECT held_micros FROM model_run_usage`).Scan(&held); e != nil || held != 10 {
		t.Fatal("the model ledger released the count", held, e)
	}
}

// noIDOperationAfterLookups leaves one OpenRouter operation with no provider ID,
// after its deadline and after the 16 lookup claims. It returns the request, the
// HTTP record and the command model_settle_maximum.
func noIDOperationAfterLookups(t *testing.T, s *Store) (runtimewire.GatewayRequest, *routerHTTP, recovery.Command) {
	t.Helper()
	ctx := context.Background()
	q := routerDeadline(t, s, modelRequest(t, s), 900*time.Millisecond)
	f := &routerHTTP{fail: "402", noID: true}
	if p, e := routerAdapter(t, s, f).InvokeProgress(ctx, q); e != nil || p.Progress.State != runtimewire.Unknown {
		t.Fatal(p, e)
	}
	c := settleMaximumCommand(t, s, q)
	time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
	if _, e := s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET attempts=16`); e != nil {
		t.Fatal(e)
	}
	return q, f, c
}

// settledLedger gives the money witnesses of the model operation of q as one line.
func settledLedger(t *testing.T, s *Store, q runtimewire.GatewayRequest) string {
	t.Helper()
	ctx := context.Background()
	var usage string
	if e := s.pool.QueryRow(ctx, `SELECT row_to_json(u)::text FROM model_run_usage u`).Scan(&usage); e != nil {
		t.Fatal(e)
	}
	x, e := s.Get(ctx, q.Scope)
	if e != nil {
		t.Fatal(e)
	}
	effect, e := s.GetEffect(ctx, q.Scope, q.Key)
	if e != nil {
		t.Fatal(e)
	}
	return fmt.Sprintf("%+v %s reserved=%+v used=%+v effect=%s/%+v", routerWitness(t, s), usage, x.Reserved, x.Used, effect.State, effect.Actual)
}

// Intent: after the settlement no late writer changes the ledger or sends a request.
// The command needs no fence coverage for this reason.
// Preconditions: a settled model operation with no provider ID.
// Fault: a late generation ID and two late terminal records of the original stream,
// a replay of the invocation, a drain pass, and a lookup that started before the
// settlement and ends after it (ReconcileAccounting, then Settle, as the drain does).
// Witness: the ledger errors, the HTTP request record, the model ledger, the run
// budget and the effect.
// Verdict: each late write gets a conflict or repeats the settlement. Nothing changes.
func TestRecoveryModelSettleMaximumRefusesLateWriters(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	q, f, c := noIDOperationAfterLookups(t, s)
	recoveryHTTP(s).post(t, "operator", c, 202)
	var digest string
	if e := s.pool.QueryRow(ctx, `SELECT config_digest FROM model_operations`).Scan(&digest); e != nil {
		t.Fatal(e)
	}
	before := settledLedger(t, s, q)
	if e := s.BindModelID(ctx, q, digest, "gen-late"); !errors.Is(e, core.ErrConflict) {
		t.Error("late generation ID:", e)
	}
	for _, id := range []string{"", "gen-late"} {
		late := integration.Terminal(q, id, "completed", "completed", "late text", integration.Usage{Input: 10, Output: 10, Total: 20, Micros: 100})
		if e := s.CompleteModel(ctx, q, digest, late); !errors.Is(e, core.ErrConflict) {
			t.Errorf("late terminal record with ID %q: %v", id, e)
		}
	}
	a := routerAdapter(t, s, f)
	_, _ = a.InvokeProgress(ctx, q) // The deadline is over. Only the request record matters.
	if e := s.DrainModelAccounting(ctx); !errors.Is(e, core.ErrNotFound) {
		t.Error("drain after the settlement:", e)
	}
	result, e := a.ReconcileAccounting(ctx, q, false)
	if e != nil || result.Usage != (core.Budget{Tokens: 2309, Micros: 3890}) {
		t.Error("lookup after the settlement:", result, e)
	} else if e = s.Settle(ctx, q.Scope, q.Key, core.Succeeded, result.Usage); e != nil {
		t.Error("settlement with the lookup result:", e)
	}
	if f.seen() != "POST /api/v1/chat/completions" {
		t.Error("a second request:", f.seen())
	}
	if after := settledLedger(t, s, q); after != before {
		t.Errorf("ledger changed\nbefore %s\n after %s", before, after)
	}
}

// Intent: two different settle commands for one operation never settle it twice.
// Fault: two commands with different operation IDs at the same time. A barrier
// transaction holds the recovery authority row for 500 ms, so both commands are in
// flight together. Each command waits at its FOR SHARE read of that row, or at the
// run row behind the other command.
// Witness: the two results, the command table, the model ledger and the run budget.
// Verdict: one command succeeds and the other is denied. One command is stored,
// and the cost is recorded one time.
func TestRecoveryModelSettleMaximumConcurrentCommands(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	q, f, c := noIDOperationAfterLookups(t, s)
	barrier, e := s.pool.Begin(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer barrier.Rollback(context.Background())
	if _, e = barrier.Exec(ctx, `SELECT 1 FROM recovery_authority WHERE singleton FOR UPDATE`); e != nil {
		t.Fatal(e)
	}
	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			d := c
			d.OperationID = fmt.Sprintf("settle-%d", i)
			d.IdempotencyKey = d.OperationID
			_, errs[i] = s.ChangeRecovery(ctx, "server-operator", d)
		}(i)
	}
	time.Sleep(500 * time.Millisecond)
	if e = barrier.Rollback(ctx); e != nil {
		t.Fatal(e)
	}
	wg.Wait()
	if !(errs[0] == nil && errors.Is(errs[1], core.ErrDenied) || errs[1] == nil && errors.Is(errs[0], core.ErrDenied)) {
		t.Fatal("not one success and one refusal:", errs)
	}
	var stored int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM recovery_commands`).Scan(&stored); e != nil || stored != 1 {
		t.Fatal("stored commands", stored, e)
	}
	w := routerWitness(t, s)
	x, e := s.Get(ctx, q.Scope)
	if e != nil || w.Used != 3890 || w.HeldMicros != 0 || x.Used != (core.Budget{Tokens: 2309, Micros: 3890}) || x.Reserved != (core.Budget{}) {
		t.Fatalf("the cost is not recorded one time: %+v %+v %v", w, x, e)
	}
	if f.seen() != "POST /api/v1/chat/completions" {
		t.Fatal(f.seen())
	}
}
