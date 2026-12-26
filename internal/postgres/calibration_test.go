package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"os"
	"strings"
	"testing"
	"time"
)

func calibrationDB(t *testing.T) (*Store, string) {
	t.Helper()
	if os.Getenv("ORCHESTRATOR_TEST_POSTGRES_URL") == "" && os.Getenv("ORCHESTRATOR_TEST_STRICT") == "1" {
		t.Fatal("root-owned SQL fixture required")
	}
	return database(t)
}

func TestOrdinaryRowsKeepPolicyAndNullCalibrationBytes(t *testing.T) {
	s, _ := calibrationDB(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "ordinary"}
	budget := core.Budget{Micros: 100}
	if _, e := s.Create(ctx, k, budget); e != nil {
		t.Fatal(e)
	}
	var limits, ceiling, unit []byte
	var deadline *time.Time
	if e := s.pool.QueryRow(ctx, `SELECT execution_limits,execution_ceiling,calibration_unit,calibration_deadline FROM experiments WHERE id='ordinary'`).Scan(&limits, &ceiling, &unit, &deadline); e != nil {
		t.Fatal(e)
	}
	want, _ := json.Marshal(execution.DefaultLimits())
	if !bytes.Equal(limits, want) || !bytes.Equal(ceiling, want) || unit != nil || deadline != nil {
		t.Fatal("ordinary bytes changed")
	}
	p, e := s.Policy(ctx, k)
	if e != nil {
		t.Fatal(e)
	}
	got, _ := json.Marshal(p)
	expected, _ := json.Marshal(core.Policy{SchemaVersion: 1, Revision: 1, Limits: execution.DefaultLimits(), Ceiling: execution.DefaultLimits()})
	if !bytes.Equal(got, expected) {
		t.Fatal("ordinary GET gained fields", string(got))
	}
}

func TestCalibrationSQLPairAndImmutability(t *testing.T) {
	s, _ := calibrationDB(t)
	ctx := context.Background()
	insertHistoricalCalibration(t, s)
	for _, query := range []string{`UPDATE experiments SET calibration_deadline=calibration_deadline+interval '1 second'`, `UPDATE experiments SET calibration_unit=NULL,calibration_deadline=NULL`, `UPDATE experiments SET calibration_unit=calibration_unit || ' '::bytea`, `INSERT INTO experiments(org,id,revision,limit_tokens,limit_micros,cell_id,routing_generation,calibration_unit) VALUES('org','bad',1,0,10,'local',1,'x'::bytea)`} {
		if _, e := s.pool.Exec(ctx, query); e == nil {
			t.Fatal("mutable/unpaired calibration accepted", query)
		}
	}
}

func historicalOrdinaryCleanup(ctx context.Context, t *testing.T, s *Store, start time.Time) (*runtimetest.Kubernetes, runtimewire.PoolConfig, []byte) {
	t.Helper()
	var e error
	h := strings.Repeat("a", 64)
	d := start.Add(time.Minute)
	var stored []byte
	var storedDeadline *time.Time
	limits, _ := json.Marshal(execution.DefaultLimits())
	if _, e = s.pool.Exec(ctx, `INSERT INTO experiments(org,id,revision,limit_tokens,limit_micros,reserved_micros,execution_created_at,execution_limits,execution_ceiling,calibration_unit,calibration_deadline) VALUES('org','run',1,0,100,10,$1,$2,$2,$3,$4)`, start, limits, stored, storedDeadline); e != nil {
		t.Fatal(e)
	}
	if _, e = s.pool.Exec(ctx, `INSERT INTO recovery_scopes(org,run,namespace,epoch) SELECT 'org','run',admission_namespace,epoch FROM recovery_authority WHERE singleton`); e != nil {
		t.Fatal(e)
	}
	if _, e = s.pool.Exec(ctx, `INSERT INTO agent_states(org,run,agent,program_digest,program_version,state,cell_id,routing_generation) VALUES('org','run','a',$1,'oci-step/v1','{}','local',1)`, h); e != nil {
		t.Fatal(e)
	}
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	cfg := testRuntimeConfig(&runtimeProvider{})
	cfg.Pool.ID = "ha-solver"
	cfg.Pool.Admission = "disposable-smoke"
	cfg.Pool.Qualification = "contract-tested-unqualified"
	cfg.Pool.ProviderBinding = f.Provider.ConfigurationDigest()
	cfg.TestOnly = false
	cfg.Provider = f.Provider
	cfg.HTTP = f.Provider.RunnerHTTP()
	if e = s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), false); e != nil {
		t.Fatal(e)
	}
	input := []byte(`{"fixture":"original historical input"}`)
	p := runtimewire.Placement{Binding: runtimewire.Binding{Organization: "org", Run: "run", Agent: "a", Attempt: h}, Pool: cfg.Pool, InputDigest: program.Digest(input), Credential: s.attemptKey(h), Deadline: d}
	// Populate only the existing independent loopback fixture with the actual
	// adapter's protocol, before measuring cleanup. No real resources are created.
	o, e := f.Provider.Progress(ctx, p, runtimewire.Object{}, func(runtimewire.Object) error { return nil })
	if e != nil || o.Pending {
		t.Fatal("historical provider fixture", o.Pending, e)
	}
	p.Credential = nil
	pb, _ := json.Marshal(p)
	ob, _ := json.Marshal(o)
	if _, e = s.pool.Exec(ctx, `INSERT INTO runtime_attempts(org,run,agent,decision,cursor,attempt,input,placement,state,object) VALUES('org','run','a','decision',1,$1,$2,$3,'ready',$4)`, h, input, pb, ob); e != nil {
		t.Fatal(e)
	}
	f.Mu.Lock()
	f.Requests = nil
	f.Mu.Unlock()
	return f, cfg, stored
}

func cleanupMutations(f *runtimetest.Kubernetes) []string {
	f.Mu.Lock()
	defer f.Mu.Unlock()
	var out []string
	for _, request := range f.Requests {
		if !strings.HasPrefix(request, "GET ") {
			out = append(out, request)
		}
	}
	return out
}

func TestOrdinaryCleanupProofExpiryPreventsFinalSend(t *testing.T) {
	for _, delay := range []bool{false, true} {
		t.Run(map[bool]string{false: "live", true: "expires-during-saver"}[delay], func(t *testing.T) {
			s, _ := calibrationDB(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			f, _, raw := historicalOrdinaryCleanup(ctx, t, s, time.Now().UTC().Truncate(time.Microsecond).Add(-11*time.Hour/2))
			// Independent observed termination makes the real adapter checkpoint its
			// termination observation through Store.providerSaver before finalizer PATCH.
			f.Mu.Lock()
			for key, obj := range f.Objects {
				if strings.HasPrefix(key, "sandboxes/") {
					obj["metadata"].(map[string]any)["deletionTimestamp"] = time.Now().UTC().Format(time.RFC3339Nano)
				}
				if strings.HasPrefix(key, "pods/") {
					obj["status"].(map[string]any)["containerStatuses"].([]any)[0].(map[string]any)["state"] = map[string]any{"terminated": map[string]any{"finishedAt": time.Now().UTC().Format(time.RFC3339Nano)}}
				}
			}
			f.Mu.Unlock()
			if delay {
				if _, e := s.pool.Exec(ctx, `CREATE FUNCTION delay_cleanup_save() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(0.8); RETURN NEW; END $$; CREATE TRIGGER delay_cleanup_save BEFORE UPDATE OF object ON runtime_attempts FOR EACH ROW EXECUTE FUNCTION delay_cleanup_save()`); e != nil {
					t.Fatal(e)
				}
			}
			if _, e := s.pool.Exec(ctx, `UPDATE recovery_authority SET held=true`); e != nil {
				t.Fatal(e)
			}
			r, e := s.readAttempt(ctx, core.Scope{OrganizationID: "org", ExperimentID: "run"}, "a", "decision")
			if e != nil {
				t.Fatal(e)
			}
			proof := recoveryProof("cleanup-proof", "recovery_transport", core.Scope{OrganizationID: "org", ExperimentID: "run"}, r.Attempt, r.State, program.Digest(r.Input))
			proof.Agent = "a"
			proof.Coverage = append(proof.Coverage, "runtime_cleanup")
			proof.ExpiresAt = time.Now().Add(3 * time.Second)
			if delay {
				proof.ExpiresAt = time.Now().Add(400 * time.Millisecond)
			}
			a := fixtureActivation()
			a.Evidence = []recovery.Evidence{proof}
			if e = s.ConfigureRecovery(ctx, a); e != nil {
				t.Fatal(e)
			}
			e = s.ReconcileRuntimeCleanup(ctx, proof.Scope, "a", "decision")
			want := 1
			if delay {
				want = 0
			}
			if wire := cleanupMutations(f); len(wire) != want {
				t.Fatalf("cleanup proof final send: %v want %d (error %v)", wire, want, e)
			}
			var got, object []byte
			var liability int64
			if err := s.pool.QueryRow(ctx, `SELECT e.calibration_unit,e.reserved_micros,r.object FROM experiments e JOIN runtime_attempts r ON r.org=e.org AND r.run=e.id`).Scan(&got, &liability, &object); err != nil || !bytes.Equal(got, raw) || liability != 10 || !bytes.Contains(object, []byte(`"Terminated":true`)) {
				t.Fatal("real saver/original liability witness", liability, err, string(object))
			}
		})
	}
}

// Independent SQL seeds a historical row without any removed admission producer.
func insertHistoricalCalibration(t *testing.T, s *Store) (core.Scope, []byte, time.Time) {
	t.Helper()
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "legacy-calibration"}
	raw := []byte(`{"stage":"pilot-one"}`)
	deadline := time.Now().UTC().Truncate(time.Microsecond).Add(time.Minute)
	limits, _ := json.Marshal(execution.DefaultLimits())
	if _, err := s.pool.Exec(ctx, `INSERT INTO experiments(org,id,revision,limit_tokens,limit_micros,reserved_micros,execution_limits,execution_ceiling,calibration_unit,calibration_deadline) VALUES($1,$2,1,0,100,10,$3,$3,$4,$5)`, k.OrganizationID, k.ExperimentID, limits, raw, deadline); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO recovery_scopes(org,run,namespace,epoch) SELECT $1,$2,admission_namespace,epoch FROM recovery_authority WHERE singleton`, k.OrganizationID, k.ExperimentID); err != nil {
		t.Fatal(err)
	}
	return k, raw, deadline
}

// historicalDispatchRefusals gives the progress dispatch route a valid OCI input
// and a configured provider. An ordinary positive control uses that same route first.
func historicalDispatchRefusals(t *testing.T, s *Store, historical core.Scope) {
	t.Helper()
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	progress := &progressProvider{t: t, launch: progressLauncher{started: make(chan struct{})}}
	progressCfg := progressConfig(progress)
	if err := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{progressCfg}, []byte(strings.Repeat("k", 32)), true); err != nil {
		t.Fatal(err)
	}
	ordinary := core.Scope{OrganizationID: "org", ExperimentID: "ordinary-progress"}
	if _, err := s.Create(ctx, ordinary, core.Budget{Micros: 100}); err != nil {
		t.Fatal(err)
	}
	script := program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: progressCfg.Pool.ID, PoolRevision: progressCfg.Pool.Revision, ProfileRevision: progressCfg.Pool.ProfileRevision, Image: progressCfg.Pool.Image}}
	a := registerProgress(t, s, ordinary, "a", script)
	if _, err := s.AppendEvent(ctx, ordinary, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	next, err := s.NextInput(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = s.RemoteStepProgress(ctx, a, next.Input); err != nil || progress.creates.Load() != 1 || progress.executes.Load() != 1 {
		t.Fatal("ordinary progress dispatch positive control", err, progress.creates.Load(), progress.executes.Load())
	}
	// Historical rows predate the removed admission producer. Seed a matching
	// activation directly so the progress route passes its activation-row check.
	a.Scope = historical
	a.Seal()
	in := next.Input
	in.Scope, in.ActivationID = historical, a.ID()
	in.DecisionID = program.DecisionID(a.ID(), in.Cursor)
	if err = in.Validate(); err != nil {
		t.Fatal("historical input precondition", err)
	}
	intent, _ := json.Marshal(a)
	storedProgram, _ := json.Marshal(script)
	if _, err = s.pool.Exec(ctx, `UPDATE agent_states SET program=$3,program_digest=$4,program_version='oci-step/v1',active_generation=1,status='active' WHERE org=$1 AND run=$2 AND agent='a'`, historical.OrganizationID, historical.ExperimentID, storedProgram, script.Digest()); err != nil {
		t.Fatal(err)
	}
	if _, err = s.pool.Exec(ctx, `INSERT INTO agent_activations(org,run,agent,generation,intent,state,cell_id,routing_generation) VALUES($1,$2,'a',1,$3,'active',$4,1)`, historical.OrganizationID, historical.ExperimentID, intent, s.cell); err != nil {
		t.Fatal(err)
	}
	if err = s.shared(ctx, historical, func(tx pgx.Tx, _ core.Experiment) error { _, _, e := activationRow(ctx, tx, a); return e }); err != nil {
		t.Fatal("historical activation precondition", err)
	}
	if _, _, err = s.RemoteStepProgress(ctx, a, in); !errors.Is(err, core.ErrDenied) {
		t.Fatal("historical progress dispatch escaped fence", err)
	}
	if progress.creates.Load() != 1 || progress.executes.Load() != 1 {
		t.Fatal("historical dispatch sent provider/runner requests", progress.creates.Load(), progress.executes.Load())
	}
	var attempts, effects int
	var state string
	if err = s.pool.QueryRow(ctx, `SELECT count(*),min(state) FROM runtime_attempts WHERE org=$1 AND run=$2`, historical.OrganizationID, historical.ExperimentID).Scan(&attempts, &state); err != nil || attempts != 1 || state != "creating" {
		t.Fatal("historical dispatch changed attempt ownership", attempts, state, err)
	}
	if err = s.pool.QueryRow(ctx, `SELECT count(*) FROM effects WHERE org=$1 AND run=$2`, historical.OrganizationID, historical.ExperimentID).Scan(&effects); err != nil || effects != 0 {
		t.Fatal("historical dispatch acquired an effect", effects, err)
	}
}

// Fault: an immutable historical calibration row is offered to ordinary routes.
// Witness: provider/runner counters, retained SQL bytes, attempts and budgets.
// Verdict: registration, the progress dispatch route and cleanup refuse authority while
// preserving the original liability; ordinary positive controls still succeed.
func TestHistoricalCalibrationRowsKeepAuthorityAndLiabilityFenced(t *testing.T) {
	s, _ := calibrationDB(t)
	ctx := context.Background()
	k, raw, deadline := insertHistoricalCalibration(t, s)
	if err := refuseLegacyCalibration(ctx, s.pool, k); !errors.Is(err, core.ErrDenied) {
		t.Fatal("historical authority became ordinary", err)
	}
	registration := execution.Registration{Version: 1, OperationID: "register", IdempotencyKey: "register", ExpectedRevision: 1, AgentID: "a", InitialState: []byte(`{}`), Program: program.Script{Version: "scripted/v1", CopyEvent: true}}
	if _, err := s.RegisterAgent(ctx, k, registration); !errors.Is(err, core.ErrDenied) {
		t.Fatal("historical registration escaped fence", err)
	}
	if _, err := s.Create(ctx, k, core.Budget{Micros: 100}); !errors.Is(err, core.ErrConflict) {
		t.Fatal("historical ID replay became ordinary", err)
	}
	// Historical attempts already have an agent. Seed it after the refused fresh registration.
	if _, err := s.pool.Exec(ctx, `INSERT INTO agent_states(org,run,agent,program_digest,program_version,state,cell_id,routing_generation) VALUES($1,$2,'a',$3,'scripted/v1','{}'::bytea,'local',1)`, k.OrganizationID, k.ExperimentID, program.Digest([]byte("historical-agent"))); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `INSERT INTO runtime_attempts(org,run,agent,decision,cursor,attempt,input,placement,state) VALUES($1,$2,'a','decision',1,$3,'{}'::bytea,'{}'::bytea,'creating')`, k.OrganizationID, k.ExperimentID, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	if err := s.ReconcileRuntimeCleanup(ctx, k, "a", "decision"); !errors.Is(err, core.ErrDenied) {
		t.Fatal("historical cleanup acquired ordinary authority", err)
	}
	historicalDispatchRefusals(t, s, k)
	policy, err := s.Policy(ctx, k)
	if err != nil || policy.CalibrationUnitSHA256 != program.Digest(raw) || policy.CalibrationDeadline == nil || !policy.CalibrationDeadline.Equal(deadline) {
		t.Fatal("historical policy evidence changed", policy, err)
	}
	state, err := s.Get(ctx, k)
	if err != nil || state.Reserved.Micros != 10 || state.Used != (core.Budget{}) {
		t.Fatal("historical liability changed", state, err)
	}
	var stored []byte
	var storedDeadline time.Time
	var cleanup string
	if err = s.pool.QueryRow(ctx, `SELECT e.calibration_unit,e.calibration_deadline,r.cleanup FROM experiments e JOIN runtime_attempts r ON r.org=e.org AND r.run=e.id WHERE e.org=$1 AND e.id=$2`, k.OrganizationID, k.ExperimentID).Scan(&stored, &storedDeadline, &cleanup); err != nil || !bytes.Equal(stored, raw) || !storedDeadline.Equal(deadline) || cleanup != "pending" {
		t.Fatal("denial changed original bytes or cleanup ownership", err, cleanup)
	}
	ordinary := core.Scope{OrganizationID: "org", ExperimentID: "ordinary-positive"}
	if _, err = s.Create(ctx, ordinary, core.Budget{Micros: 100}); err != nil {
		t.Fatal(err)
	}
	if err = refuseLegacyCalibration(ctx, s.pool, ordinary); err != nil {
		t.Fatal("ordinary authority positive control", err)
	}
	if _, err = s.RegisterAgent(ctx, ordinary, registration); err != nil {
		t.Fatal("ordinary registration positive control", err)
	}
}
