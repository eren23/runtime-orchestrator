package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"strings"
	"sync"
	"testing"
	"time"
)

// physicalInput is the input of slotInput, one OCI step on progress version 1.
func physicalInput(t *testing.T, s *Store, k core.Scope, agent string, cfg runtimewire.PoolConfig) program.Input {
	t.Helper()
	_, in := slotInput(t, s, k, agent, cfg)
	return in
}

// Intent: one last physical unit across independent replicas/runs/tenants.
// Preconditions: real PostgreSQL, three committed attempts. Fault: concurrent
// admissions through separate connections. Witness: independent SQL money/attempt
// rows. Invariant: exactly four paid intents; loser owns nothing. Deadline 20s.
// Cleanup: isolated fixture schema. This is ledger evidence, not provider scale.
func TestPhysicalLastSlotAcrossReplicas(t *testing.T) {
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := testRuntimeConfig(&runtimeProvider{})
	cfg.Organizations = []string{"org", "other"}
	key := []byte(strings.Repeat("k", 32))
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e != nil {
		t.Fatal(e)
	}
	inputs := make([]program.Input, 5)
	activations := make([]execution.Activation, 5)
	for i := range inputs {
		org := "org"
		if i == 4 {
			org = "other"
		}
		activations[i], inputs[i] = slotInput(t, s, core.Scope{OrganizationID: org, ExperimentID: fmt.Sprintf("r%d", i)}, "a", cfg)
	}
	for i := 0; i < 3; i++ {
		if _, e := s.admitRuntime(ctx, inputs[i], cfg); e != nil {
			t.Fatal(e)
		}
	}
	second, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, second)
	defer second.Close()
	if e = second.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e != nil {
		t.Fatal(e)
	}
	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for i, store := range []*Store{s, second} {
		wg.Add(1)
		go func(i int, store *Store) {
			defer wg.Done()
			<-start
			_, err := store.admitRuntime(ctx, inputs[i+3], cfg)
			errs <- err
		}(i, store)
	}
	close(start)
	wg.Wait()
	close(errs)
	wins := 0
	for err := range errs {
		if err == nil {
			wins++
		} else if errors.Is(err, core.ErrExhausted) {
			t.Fatal("temporary physical saturation exhausted money", err)
		}
	}
	if wins != 1 {
		t.Fatalf("last physical slot admitted %d contenders; want one", wins)
	}
	for i, in := range inputs[3:] {
		if _, err := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID); errors.Is(err, core.ErrNotFound) {
			acts := execution.Activities{Store: s}
			got, err := acts.ExecutionDecideScheduled(ctx, execution.ProgressStepInput{Activation: activations[3+i], Step: execution.StepInput{Input: in}})
			if err != nil || got.Busy == nil || got.Busy.Deadline.IsZero() {
				t.Fatalf("physical saturation must be successful finite timer wait: %+v %v", got, err)
			}
		}
	}

	witness, e := pgx.Connect(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer witness.Close(context.Background())
	var attempts, money int
	if e = witness.QueryRow(ctx, `SELECT count(*),COALESCE(sum(maximum_micros),0) FROM effects`).Scan(&attempts, &money); e != nil {
		t.Fatal(e)
	}
	if attempts != 4 || money != 40 {
		t.Fatal("atomic slot/money boundary", attempts, money)
	}
}

func TestPhysicalOriginalAcceptanceDeadlineAndUnknownLegacyAge(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg := testRuntimeConfig(&runtimeProvider{})
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "age"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 100}); e != nil {
		t.Fatal(e)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	// Simulate elapsed original grant without moving any system/service clock.
	if _, e := s.pool.Exec(ctx, `UPDATE inbox_acceptance SET accepted_at=clock_timestamp()-interval '2 seconds',deadline=clock_timestamp()-interval '1 second' WHERE run='age'`); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, a)
	if e != nil || !n.Closed {
		t.Fatalf("dormant input silently received a renewed deadline: closed=%v err=%v", n.Closed, e)
	}
}

func TestPhysicalReservationKeepsOriginalGrantDeadline(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg := testRuntimeConfig(&runtimeProvider{})
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	in := physicalInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "grant"}, "a", cfg)
	var deadline time.Time
	if e := s.pool.QueryRow(ctx, `UPDATE agent_step_grants SET deadline=clock_timestamp()+interval '5 seconds' WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 RETURNING deadline`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID).Scan(&deadline); e != nil {
		t.Fatal(e)
	}
	attempt, e := s.admitRuntime(ctx, in, cfg)
	if e != nil {
		t.Fatal(e)
	}
	var placement runtimewire.Placement
	if e = json.Unmarshal(attempt.Placement, &placement); e != nil {
		t.Fatal(e)
	}
	if placement.Deadline.After(deadline) {
		t.Fatal("physical promotion extended original grant deadline", placement.Deadline, deadline)
	}
}

// Real PG release CAS protocol, not a provider termination qualification. The
// production wire checkpoint and independent provider ledger are tested above.
func TestPhysicalReleaseGenerationAndMoneyAreIndependent(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cfg := testRuntimeConfig(&runtimeProvider{})
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	in := physicalInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "release"}, "a", cfg)
	r, e := s.admitRuntime(ctx, in, cfg)
	if e != nil {
		t.Fatal(e)
	}
	var p runtimewire.Placement
	if e = json.Unmarshal(r.Placement, &p); e != nil {
		t.Fatal(e)
	}
	o := runtimewire.Object{Binding: p.Binding, InputDigest: p.InputDigest, RunnerURL: "https://fixture.invalid", ExecutionIdentity: "container"}
	o.Binding.UID = "sandbox"
	o.Binding.PhysicalUID = "pod"
	o.Binding.Incarnation = "boot"
	terminated := o
	terminated.Terminated = true
	release := func(obs runtimewire.Object) error {
		return s.mutate(ctx, in.Scope, func(tx pgx.Tx, _ core.Experiment) error {
			return releasePhysical(ctx, tx, in.Scope, in.AgentID, in.DecisionID, p, o, obs, cfg)
		})
	}
	bad := terminated
	bad.Binding.PhysicalUID = "successor"
	if e = release(bad); !errors.Is(e, core.ErrConflict) {
		t.Fatal("stale binding accepted", e)
	}
	for i := 0; i < 2; i++ {
		if e = release(terminated); e != nil {
			t.Fatal(e)
		}
	}
	var active int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE NOT released`).Scan(&active); e != nil || active != 0 {
		t.Fatal("release not exactly once", active, e)
	}
	x, e := s.Get(ctx, in.Scope)
	if e != nil || x.Reserved.Micros != 10 {
		t.Fatal("physical release settled unknown billing", x, e)
	}
}
