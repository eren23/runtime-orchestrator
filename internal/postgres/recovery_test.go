package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"strings"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
)

// Intent: a DB copy alone cannot confer dispatch/admission authority. Positive
// control is a normally activated fixture. Fault: open a second process without
// its protected activation. Witness: real SQL scope count and read result.
// Invariant: inspection survives; fresh admissions fail closed. Deadline 10s;
// database(t) owns isolated schema cleanup. This is local protocol evidence.
func TestRecoveryMissingActivationFailsClosed(t *testing.T) {
	s, url := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	old := core.Scope{OrganizationID: "recovery", ExperimentID: "known"}
	if _, e := s.Create(ctx, old, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	cold, e := Open(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	defer cold.Close()
	if _, e = cold.Get(ctx, old); e != nil {
		t.Fatalf("inspection unavailable: %v", e)
	}
	fresh := core.Scope{OrganizationID: "recovery", ExperimentID: "ambiguous-retry"}
	if _, e = cold.Create(ctx, fresh, core.Budget{}); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("missing protected activation admitted fresh identity: %v", e)
	}
	var n int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM experiments WHERE org=$1 AND id=$2`, fresh.OrganizationID, fresh.ExperimentID).Scan(&n); e != nil || n != 0 {
		t.Fatalf("independent SQL witness: rows=%d err=%v", n, e)
	}
}

func TestRecoveryHoldFencesOriginalReservedEffect(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "recovery", ExperimentID: "original"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 10}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: "before", ExpectedRevision: 1, Maximum: core.Budget{Micros: 5}}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.pool.Exec(ctx, `UPDATE recovery_authority SET held=true WHERE singleton`); e != nil {
		t.Fatal(e)
	}
	if e := s.Dispatch(ctx, k, "before", 1); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("hold allowed reserved effect dispatch: %v", e)
	}
	if _, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: "after", ExpectedRevision: 1}); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("hold allowed reservation: %v", e)
	}
	v, e := s.GetEffect(ctx, k, "before")
	if e != nil || v.State != core.Reserved {
		t.Fatalf("original ownership changed: %+v %v", v, e)
	}
	if _, e = s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", ExpectedRevision: 1, Kind: core.CommandCancel}); e != nil {
		t.Fatalf("authority fence blocked during hold: %v", e)
	}
}

// Snapshot-tail witness: retain the pre-work database contents in a separate
// isolated schema, acknowledge+dispatch in the live schema, then activate the
// old snapshot with a fresh protected namespace. The effect witness survives
// outside restored rows. This is local restore protocol, not backup/HA proof.
func TestRecoverySnapshotTailRetryCannotRecreateWork(t *testing.T) {
	snapshot, _ := database(t)
	live, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// Capture all nonempty tables in this known-empty deployment before work.
	var sourceSchema string
	if e := live.pool.QueryRow(ctx, `SELECT current_schema()`).Scan(&sourceSchema); e != nil {
		t.Fatal(e)
	}
	tx, e := snapshot.pool.Begin(ctx)
	if e != nil {
		t.Fatal(e)
	}
	for _, table := range []string{"retention_config", "artifact_quota_lock", "recovery_authority", "slim_schema"} {
		target := pgx.Identifier{table}.Sanitize()
		source := pgx.Identifier{sourceSchema, table}.Sanitize()
		if _, e = tx.Exec(ctx, "DELETE FROM "+target); e != nil {
			tx.Rollback(ctx)
			t.Fatal(e)
		}
		if _, e = tx.Exec(ctx, "INSERT INTO "+target+" SELECT * FROM "+source); e != nil {
			tx.Rollback(ctx)
			t.Fatal(e)
		}
	}
	if e = tx.Commit(ctx); e != nil {
		t.Fatal(e)
	}
	old := core.Scope{OrganizationID: "o", ExperimentID: "acknowledged-after-backup"}
	if _, e := live.Create(ctx, old, core.Budget{Micros: 5}); e != nil {
		t.Fatal(e)
	}
	if _, e := live.Reserve(ctx, old, core.EffectRequest{OperationID: "external-call", ExpectedRevision: 1, Maximum: core.Budget{Micros: 5}}); e != nil {
		t.Fatal(e)
	}
	if e := live.Dispatch(ctx, old, "external-call", 1); e != nil {
		t.Fatal(e)
	}
	// Independent source witness remains dispatched while the snapshot has none.
	effect, e := live.GetEffect(ctx, old, "external-call")
	if e != nil || effect.State != core.Dispatched {
		t.Fatal(effect, e)
	}
	a := recovery.Activation{Deployment: "restore-deployment", Epoch: 2, Namespace: "restore-0123456789abcdef"}
	proof := recoveryProof("all-old-authorities", "fence", core.Scope{}, "", "", program.Digest([]byte("fixture-fence-evidence")))
	proof.Epoch = 2
	proof.Generation = 2
	proof.Deployment = a.Deployment
	a.Evidence = []recovery.Evidence{proof}
	if e = snapshot.InstallRecovery(ctx, recovery.Install{Activation: a, ExpectedEpoch: 1, Mode: "restore", Actor: "fixture-restore", Reason: "restore protocol test"}); e != nil {
		t.Fatal(e)
	}
	if e = snapshot.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	fresh := core.Scope{OrganizationID: "o", ExperimentID: a.Namespace + "-explicit-new"}
	if _, e = snapshot.Create(ctx, fresh, core.Budget{}); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("restore not initially held: %v", e)
	}
	clear := recovery.Command{OperationID: "clear", IdempotencyKey: "clear", ExpectedEpoch: 2, ExpectedGeneration: 2, Action: "clear", Reason: "independent fixture fences complete", EvidenceReference: proof.Reference}
	recoveryHTTP(snapshot).post(t, "operator", clear, 202)
	if _, e = snapshot.Create(ctx, old, core.Budget{}); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("lost-tail replay recreated prior effect scope: %v", e)
	}
	if _, e = snapshot.Create(ctx, fresh, core.Budget{}); e != nil {
		t.Fatalf("explicit new scope positive control: %v", e)
	}
	var n int
	if e = snapshot.pool.QueryRow(ctx, `SELECT count(*) FROM experiments WHERE org=$1 AND id=$2`, old.OrganizationID, old.ExperimentID).Scan(&n); e != nil || n != 0 {
		t.Fatalf("restored identity witness %d %v", n, e)
	}
}

func TestRecoveryHoldNeedsIndependentTransportRestrictions(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := &runtimeProvider{t: t, s: s, live: true}
	cfg := testRuntimeConfig(p)
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "transport"}
	act, in := recoveryProgressInput(t, s, k, "a", cfg)
	if _, pr, e := runtimeStepToEnd(ctx, s, act, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	if _, e := s.pool.Exec(ctx, `UPDATE recovery_authority SET held=true WHERE singleton`); e != nil {
		t.Fatal(e)
	}
	p.live = false
	if e := s.ReconcileRuntimeCleanup(ctx, k, "a", in.DecisionID); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("shared retained HMAC treated as independent Execute revocation: %v", e)
	}
	r, e := s.readAttempt(ctx, k, "a", in.DecisionID)
	if e != nil {
		t.Fatal(e)
	}
	proof := recoveryProof("restricted-original", "recovery_transport", k, r.Attempt, r.State, program.Digest(r.Input))
	proof.Agent = "a"
	proof.Coverage = append(proof.Coverage, "runtime_cleanup", "runner_lookup_only")
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e = s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	if e = s.ReconcileRuntimeCleanup(ctx, k, "a", in.DecisionID); e != nil {
		t.Fatalf("independently restricted original cleanup: %v", e)
	}
	x, e := s.Get(ctx, k)
	if e != nil || x.Reserved.Micros != 0 || p.creates != 1 || p.launch.calls != 1 {
		t.Fatal(x, e, p.creates, p.launch.calls)
	}
}
