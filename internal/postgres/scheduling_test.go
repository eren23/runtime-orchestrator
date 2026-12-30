package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"testing"
	"time"
)

func TestAcceptedCommandSchedulingProvenanceSurvivesReopen(t *testing.T) {
	s, dsn := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	command := core.Command{OperationID: "op", IdempotencyKey: "op", Kind: core.CommandCancel, ExpectedRevision: 1}
	if _, err := s.Accept(ctx, k, command); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenForCell(ctx, dsn, "other", 2)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	bindFixtureRecovery(t, reopened)
	claim, err := reopened.Claim(ctx, k, "owner", time.Now(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(claim)
	var fields map[string]any
	_ = json.Unmarshal(raw, &fields)
	if fields["SchedulingVersion"] != float64(1) {
		t.Fatalf("durably accepted provenance absent after reopen: %s", raw)
	}
	// Simulate an accepted pre-upgrade row: exact retry must never backfill its
	// provenance, even after reopening with another process/cell configuration.
	if _, err := s.pool.Exec(ctx, `DELETE FROM command_scheduling`); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.Accept(ctx, k, command); err != nil {
		t.Fatal(err)
	}
	old, err := reopened.Claim(ctx, k, "replacement", time.Now().Add(2*time.Second), time.Second)
	if err != nil || old.SchedulingVersion != 0 {
		t.Fatal("old accepted command reinterpreted", old, err)
	}

}

func TestCommandClaimsRotateEligibleTenants(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	for _, tenant := range []string{"noisy", "quiet"} {
		for i := 0; i < 4; i++ {
			k := core.Scope{OrganizationID: tenant, ExperimentID: fmt.Sprint(i)}
			if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Accept(ctx, k, core.Command{OperationID: "op", IdempotencyKey: "op", Kind: core.CommandCancel, ExpectedRevision: 1}); err != nil {
				t.Fatal(err)
			}
		}
	}
	routed := Routed{Store: s, CellID: "local", RoutingGeneration: 1}
	first, _, err := routed.ClaimNext(ctx, "owner", time.Now(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := routed.ClaimNext(ctx, "owner", time.Now(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if first.OrganizationID == second.OrganizationID {
		t.Fatalf("quiet tenant starved behind ready noisy work: %s, %s", first.OrganizationID, second.OrganizationID)
	}
}

func TestSchedulingWaitReadsOriginalGrantAndAcceptedPhase(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "deadline"}
	limits := execution.DefaultLimits()
	limits.DurationSeconds = 1200
	if _, err := s.CreateExecution(ctx, k, core.Budget{}, limits); err != nil {
		t.Fatal(err)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, err := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	claim, err := s.ClaimActivation(ctx, "local", 1, "owner", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	next, err := s.NextInput(ctx, claim.Activation)
	if err != nil {
		t.Fatal(err)
	}
	var grant time.Time
	if err := s.pool.QueryRow(ctx, `SELECT deadline FROM agent_step_grants WHERE org=$1 AND run=$2 AND decision=$3`, k.OrganizationID, k.ExperimentID, next.Input.DecisionID).Scan(&grant); err != nil {
		t.Fatal(err)
	}
	deadline, err := s.SchedulingDeadline(ctx, k, "a", next.Input.DecisionID)
	if err != nil || !deadline.Equal(grant) || deadline.Sub(time.Now()) < 15*time.Minute {
		t.Fatal("scheduling replaced the accepted1200s grant", deadline, grant, err)
	}
	// A later limit of the run that is already over does not change the accepted step.
	if _, err := s.pool.Exec(ctx, `UPDATE experiments SET execution_created_at=execution_created_at-interval '1 day'`); err != nil {
		t.Fatal(err)
	}
	if deadline, err = s.SchedulingDeadline(ctx, k, "a", next.Input.DecisionID); err != nil || !deadline.Equal(grant) {
		t.Fatal("a lower limit of the run replaced the accepted grant", deadline, grant, err)
	}
	provision := grant.Add(-10 * time.Minute)
	executionDeadline := grant.Add(-5 * time.Minute)
	started := provision.Add(-time.Second)
	placement, _ := json.Marshal(runtimewire.Placement{Deadline: grant, ProvisionDeadline: &provision})
	object, _ := json.Marshal(runtimewire.Object{ExecutionStartedAt: &started, ExecutionDeadline: &executionDeadline})
	if _, err := s.pool.Exec(ctx, `INSERT INTO runtime_attempts(org,run,agent,decision,cursor,attempt,input,placement,object) VALUES($1,$2,'a',$3,0,'accepted-attempt','{}',$4,$5)`, k.OrganizationID, k.ExperimentID, next.Input.DecisionID, placement, object); err != nil {
		t.Fatal(err)
	}
	deadline, err = s.SchedulingDeadline(ctx, k, "a", next.Input.DecisionID)
	if err != nil || !deadline.Equal(executionDeadline) {
		t.Fatal("accepted useful execution phase reset", deadline, err)
	}
}
