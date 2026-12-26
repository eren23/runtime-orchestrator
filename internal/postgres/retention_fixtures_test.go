package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
)

// Build immutable evidence through asynchronous closure. Historical encoding
// is seeded explicitly; no old bytes are recovered.
func verificationMigrationFixture(t *testing.T, legacy bool, agents int) (*Store, core.Scope) {
	t.Helper()
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "upgrade", ExperimentID: "verification"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < agents; i++ {
		in := program.Input{Version: 1, ProgramDigest: strings.Repeat("a", 64), ProgramVersion: "scripted/v1", ActivationGeneration: 1, Scope: k, AgentID: fmt.Sprintf("a%02d", i), ActivationID: "act", DecisionID: "decision", Event: program.Event{ID: "e", Data: []byte(` { "value" : "<>&" } `)}, State: []byte(`{}`), PolicyRevision: 1, CellID: "local", RoutingGeneration: 1}
		if e := s.RegisterProgram(ctx, in); e != nil {
			t.Fatal(e)
		}
		out := program.Output{State: in.Event.Data}
		if legacy {
			ib, _ := json.Marshal(in)
			ob, _ := json.Marshal(out)
			if _, e := s.pool.Exec(ctx, `INSERT INTO agent_decisions(org,run,agent,decision,input,output,cursor,policy_revision) VALUES($1,$2,$3,'decision',$4,$5,0,1)`, k.OrganizationID, k.ExperimentID, in.AgentID, ib, ob); e != nil {
				t.Fatal(e)
			}
		} else if _, e := s.RecordDecision(ctx, in, out); e != nil {
			t.Fatal(e)
		}
	}
	fenceRetention(t, s, k)
	if _, e := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 40; i++ {
		if e := s.DrainRetention(ctx); e != nil {
			t.Fatal(e)
		}
		st, e := s.Retention(ctx, k)
		if e != nil {
			t.Fatal(e)
		}
		if st.Phase == "closed" {
			return s, k
		}
	}
	t.Fatal("closure did not finish within bound")
	return nil, k
}
func verificationEvidenceSnapshot(t *testing.T, s *Store) string {
	t.Helper()
	var snapshot string
	if e := s.pool.QueryRow(context.Background(), `SELECT json_build_array((SELECT json_agg(row_to_json(d) ORDER BY agent,decision) FROM agent_decisions d),(SELECT json_agg(row_to_json(m) ORDER BY table_index,row_key) FROM retention_manifest m))::text`).Scan(&snapshot); e != nil {
		t.Fatal(e)
	}
	return snapshot
}
func verificationMetadataSnapshot(t *testing.T, s *Store) string {
	t.Helper()
	var snapshot string
	if e := s.pool.QueryRow(context.Background(), `SELECT row_to_json(r)::text FROM run_retention r`).Scan(&snapshot); e != nil {
		t.Fatal(e)
	}
	return snapshot
}
