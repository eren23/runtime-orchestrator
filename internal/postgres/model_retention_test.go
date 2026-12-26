package postgres

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"testing"
)

func TestModelRetentionAppendsEvidenceWithoutChangingOldIndices(t *testing.T) {
	s, k := verificationMigrationFixture(t, false, 1)
	ctx := context.Background()
	before := verificationEvidenceSnapshot(t, s)
	metadata := verificationMetadataSnapshot(t, s)
	if e := s.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	if verificationEvidenceSnapshot(t, s) != before || verificationMetadataSnapshot(t, s) != metadata {
		t.Fatal("migration changed retained evidence or cursor")
	}
	if len(evidenceTables) < 19 || evidenceTables[16].name != "artifact_publications" || evidenceTables[17].name != "model_operations" || evidenceTables[18].name != "model_run_usage" {
		t.Fatal("old indices moved or new evidence missing", evidenceTables)
	}
	for i := 0; i < 10; i++ {
		if e := s.DrainRetention(ctx); e != nil {
			t.Fatal(e)
		}
	}
	st, e := s.Retention(ctx, k)
	if e != nil || !st.ReplayAvailable {
		t.Fatal(st, e)
	}
}

func TestModelCountUncertaintyBlocksRetention(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	f := &modelWitness{}
	a := modelAdapter(t, s, f)
	ctx := context.Background()
	if _, e := a.InvokeProgress(ctx, q); e != nil {
		t.Fatal(e)
	}
	p, e := a.LookupProgress(ctx, q)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Settle(ctx, q.Scope, q.Key, core.Succeeded, p.Result.Usage); e != nil {
		t.Fatal(e)
	}
	// Independent witness: count's operator allowance has no provider billing
	// evidence. Even a fenced run may not finalize or expire its liability.
	x, _ := s.Get(ctx, q.Scope)
	if x.Reserved.Micros != 10 {
		t.Fatal(x)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE experiments SET fenced=true`); e != nil {
		t.Fatal(e)
	}
	_, e = s.Accept(ctx, q.Scope, retentionCommand("close_for_retention", 1))
	if e == nil {
		t.Fatal("unknown count liability closed")
	}
}
