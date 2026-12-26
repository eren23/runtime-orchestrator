package postgres

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
	"testing"
	"time"
)

func TestRetentionExhaustedWorkLeavesActiveDuePopulation(t *testing.T) {
	s, url := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	now := time.Now().UTC()
	s.retentionClock = func() time.Time { return now }
	closing := core.Scope{OrganizationID: "exhausted", ExperimentID: "closing"}
	if _, e := s.Create(ctx, closing, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	fenceRetention(t, s, closing)
	if _, e := s.Accept(ctx, closing, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	witness, e := pgx.Connect(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	defer witness.Close(context.Background())
	// Fail the bounded manifest insertion; exhausted closes leave the active due population.
	if _, e = witness.Exec(ctx, `ALTER TABLE retention_manifest ADD CONSTRAINT fail_closing_snapshot CHECK(run!='closing'); UPDATE run_retention SET table_index=13 WHERE run='closing'`); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 16; i++ {
		if e = s.DrainRetention(ctx); e == nil {
			t.Fatal("injected persistence failure was skipped", i)
		}
		now = now.Add(3 * time.Second)
	}
	var exhausted, stillDue int
	if e = witness.QueryRow(ctx, `SELECT count(*) FILTER(WHERE attempts=16),count(*) FILTER(WHERE attempts>=16 AND next_at<=$1) FROM run_retention`, now).Scan(&exhausted, &stillDue); e != nil || exhausted != 1 {
		t.Fatal(exhausted, stillDue, e)
	}
	if stillDue != 0 {
		t.Error("exhausted rows remain in active time-ordered due population", stillDue)
	}
	control := core.Scope{OrganizationID: "exhausted", ExperimentID: "eligible"}
	if _, e = s.Create(ctx, control, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	fenceRetention(t, s, control)
	if _, e = s.Accept(ctx, control, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, control, "closed")
	if e = witness.QueryRow(ctx, `SELECT count(*) FROM run_retention WHERE run='closing' AND attempts=16`).Scan(&exhausted); e != nil || exhausted != 1 {
		t.Fatal("eligible progress retried exhausted work", exhausted, e)
	}
	var commands int
	if e = witness.QueryRow(ctx, `SELECT count(*) FROM commands WHERE run='closing'`).Scan(&commands); e != nil || commands != 2 {
		t.Fatal("failed close erased evidence", commands, e)
	}
}
