package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"net/http/httptest"
	"testing"
	"time"
)

// Legacy NULL means the original v1 defaults. If migration leaves the ceiling
// NULL, a live reduction followed by another migration freezes the lower cap.
func TestPolicyLegacyNullMigrationPreservesOriginalCeiling(t *testing.T) {
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "legacy-org", ExperimentID: "legacy-null"}
	// Actual legacy representation, deliberately bypassing current Create.
	if _, e := s.pool.Exec(ctx, `INSERT INTO experiments(org,id,revision,limit_tokens,limit_micros,execution_limits,execution_ceiling) VALUES($1,$2,1,10,0,NULL,NULL)`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	original := core.Limits{Version: 1, Agents: 32, Steps: 128, PendingEvents: 32, ArtifactBytes: 1048576, Fanout: 8, ProgramBytes: 32768, EventBytes: 16384, StateBytes: 16384, ActionBytes: 65536, DurationSeconds: 600}
	before, e := s.Policy(ctx, k)
	if e != nil || before.Limits != original || before.Ceiling != original {
		t.Fatal(before, e)
	}
	if e = s.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	var current, ceiling []byte
	if e = s.pool.QueryRow(ctx, `SELECT execution_limits,execution_ceiling FROM experiments WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID).Scan(&current, &ceiling); e != nil {
		t.Fatal(e)
	}
	if current == nil || ceiling == nil {
		t.Fatal("legacy effective limits/ceiling left NULL after first migration")
	}
	var stored core.Limits
	if e = json.Unmarshal(ceiling, &stored); e != nil || stored != original {
		t.Fatal(stored, e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", Content: []byte("xx"), MediaType: "text/plain"}}})
	for _, event := range []string{"one", "two"} {
		if _, e = s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: event, ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{}`)}); e != nil {
			t.Fatal(e)
		}
	}
	a := activationFor(k, "a", 1)
	for i := 0; i < 2; i++ {
		decide(t, s, a)
		if _, e = s.DispatchAction(ctx, a); e != nil {
			t.Fatal(e)
		}
	}
	if _, e = s.Accept(ctx, k, policyCommand("lower", 1, `{"schema_version":1,"type":"policy.patch","limits":{"max_agents":1,"per_agent_steps":1,"per_agent_artifact_bytes":1}}`)); e != nil {
		t.Fatal(e)
	}
	if e = s.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	reopened, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, reopened)
	defer reopened.Close()
	p, e := reopened.Policy(ctx, k)
	if e != nil || p.Ceiling != original || p.Limits.Steps != 1 {
		t.Fatal("remigration changed original ceiling", p, e)
	}
	// API must still advertise the original aggregate exposure, even below usage.
	h := httpapi.NewHandler(reopened, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"reader": {OrganizationID: k.OrganizationID, Subject: "reader", Role: httpapi.Reader}}))
	req := httptest.NewRequest("GET", "/v1/experiments/legacy-null/execution-limits", nil)
	req.Header.Set("Authorization", "Bearer reader")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	var aggregate struct {
		Steps int64 `json:"maximum_run_steps"`
		Bytes int64 `json:"maximum_run_artifact_bytes"`
	}
	if e = json.Unmarshal(w.Body.Bytes(), &aggregate); e != nil || w.Code != 200 || aggregate.Steps != 4096 || aggregate.Bytes != 33554432 {
		t.Fatal(w.Code, w.Body.String(), e)
	}
	if _, e = reopened.Accept(ctx, k, policyCommand("restore", 2, `{"schema_version":1,"type":"policy.patch","limits":{"max_agents":32,"per_agent_steps":128,"per_agent_artifact_bytes":1048576}}`)); e != nil {
		t.Fatal("lawful restore rejected", e)
	}
	p, e = reopened.Policy(ctx, k)
	if e != nil || p.Limits != original || p.Ceiling != original || p.Revision != 3 {
		t.Fatal(p, e)
	}
	var cursor, used, agents, decisions int
	if e = reopened.pool.QueryRow(ctx, `SELECT a.consumed_cursor,a.artifact_bytes,e.registered_agents,(SELECT count(*) FROM agent_decisions) FROM agent_states a JOIN experiments e ON e.org=a.org AND e.id=a.run WHERE a.org=$1 AND a.run=$2 AND a.agent='a'`, k.OrganizationID, k.ExperimentID).Scan(&cursor, &used, &agents, &decisions); e != nil || cursor != 2 || used != 4 || agents != 1 || decisions != 2 {
		t.Fatal("usage changed across migration/restore", cursor, used, agents, decisions, e)
	}
	t.Log("legacy NULL -> migration -> usage2/4 -> lower -> remigrate/reopen -> restore128/1048576; original aggregate4096/33554432 and counters2/4/1/2 preserved")
}
