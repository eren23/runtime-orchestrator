package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
)

// Intent: public metadata pagination depends on row count, not journal content
// size. Preconditions: twelve real decisions with 40KiB private state. Witness:
// independent SQL count and public response count/redaction. Deadline 15s;
// cleanup is the isolated database fixture. No latency/capacity claim.
func TestInspectionMetadataPageIndependentOfJournalSize(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "o", ExperimentID: "metadata"}
	limits := execution.DefaultLimits()
	limits.ProgramBytes = 65536
	limits.StateBytes = 65536
	if _, e := s.CreateExecution(ctx, k, core.Budget{}, limits); e != nil {
		t.Fatal(e)
	}
	payload := json.RawMessage(`{"private":"` + strings.Repeat("s", 40000) + `"}`)
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", State: payload})
	for i := 0; i < 12; i++ {
		r, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: fmt.Sprint("event-", i), Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
		if e != nil {
			t.Fatal(e)
		}
		decide(t, s, activationFor(k, "a", r.Generation))
	}
	var count int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&count); e != nil || count != 12 {
		t.Fatalf("SQL witness %d: %v", count, e)
	}
	h := httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"reader": {OrganizationID: "o", Subject: "reader", Role: httpapi.Reader}}))
	r := httptest.NewRequest("GET", "/v1/experiments/metadata/agents/a/decisions?limit=12&view=metadata", nil)
	r.Header.Set("Authorization", "Bearer reader")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var page struct {
		Decisions []map[string]any `json:"decisions"`
		Next      string           `json:"next_cursor"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &page) != nil {
		t.Fatalf("metadata response %d %s", w.Code, w.Body.String())
	}
	if len(page.Decisions) != 12 || page.Next != "12" {
		t.Fatalf("metadata page depends on private payload size: count=%d next=%q", len(page.Decisions), page.Next)
	}
	if strings.Contains(w.Body.String(), "private") || w.Body.Len() > 4096 {
		t.Fatalf("metadata disclosed journal or exceeded bounded envelope: %d", w.Body.Len())
	}
}

func TestInspectionMetadataPreservesCorruptionAndLegacyValidation(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "o", ExperimentID: "integrity"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "one", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{"retained":true}`)}); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	decide(t, s, a)
	items, _, e := s.JournalMetadata(ctx, k, "a", "decisions", 0, 10)
	if e != nil || len(items) != 1 {
		t.Fatal(items, e)
	}
	var original []byte
	if e = s.pool.QueryRow(ctx, `SELECT input FROM agent_decisions WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&original); e != nil {
		t.Fatal(e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE agent_decisions SET input=input||' '::bytea WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	if _, _, e = s.JournalMetadata(ctx, k, "a", "decisions", 0, 10); !errors.Is(e, core.ErrContentUnavailable) {
		t.Fatalf("stale summary hid corrupt source: %v", e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE agent_decisions SET input=$3 WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID, original); e != nil {
		t.Fatal(e)
	}
	// Delete only derived metadata: legacy reads still perform exact validation.
	if _, e = s.pool.Exec(ctx, `DELETE FROM inspection_projection WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	if _, _, e = s.JournalMetadata(ctx, k, "a", "decisions", 0, 10); e != nil {
		t.Fatalf("legacy fallback: %v", e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE agent_decisions SET input=input||' '::bytea WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	if _, _, e = s.JournalMetadata(ctx, k, "a", "decisions", 0, 10); !errors.Is(e, core.ErrContentUnavailable) {
		t.Fatalf("legacy exact corruption lost: %v", e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE agent_decisions SET input=$3 WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID, original); e != nil {
		t.Fatal(e)
	}
	finishRetentionAgent(t, s, a)
	fenceRetention(t, s, k)
	if _, e = s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, k, "closed")
	if _, _, e = s.JournalMetadata(ctx, k, "a", "decisions", 0, 10); e != nil {
		t.Fatalf("sealed valid metadata: %v", e)
	}
}

func TestInspectionMetadataIndexedPlan(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "o", ExperimentID: "plan"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	for _, agent := range []string{"target", "unrelated"} {
		registerScript(t, s, k, agent, program.Script{Version: "scripted/v1", CopyEvent: true})
	}
	if _, e := s.AppendEvent(ctx, k, "target", execution.Submission{Version: 1, EventID: "one", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	decide(t, s, activationFor(k, "target", 1))
	if _, e := s.pool.Exec(ctx, `INSERT INTO agent_decisions(org,run,agent,decision,input,output,cursor,policy_revision) SELECT $1,$2,'unrelated','noise-'||n,'{}','{}',n,1 FROM generate_series(1,2000) n`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	if _, e := s.pool.Exec(ctx, `ANALYZE agent_decisions`); e != nil {
		t.Fatal(e)
	}
	var raw []byte
	if e := s.pool.QueryRow(ctx, `EXPLAIN (ANALYZE,FORMAT JSON,BUFFERS) `+decisionMetadataSQL, k.OrganizationID, k.ExperimentID, "target", 0, 12).Scan(&raw); e != nil {
		t.Fatal(e)
	}
	var plans []map[string]any
	if e := json.Unmarshal(raw, &plans); e != nil {
		t.Fatal(e)
	}
	indexed := false
	var inspect func(map[string]any)
	inspect = func(node map[string]any) {
		if node["Relation Name"] == "agent_decisions" {
			if strings.Contains(fmt.Sprint(node["Node Type"]), "Index") {
				indexed = true
			}
			if n, ok := node["Actual Rows"].(float64); ok && n > 12 {
				t.Fatalf("page scanned unrelated journal rows: %s", raw)
			}
		}
		if children, ok := node["Plans"].([]any); ok {
			for _, child := range children {
				inspect(child.(map[string]any))
			}
		}
	}
	inspect(plans[0]["Plan"].(map[string]any))
	if !indexed {
		t.Fatalf("metadata driving lookup not indexed: %s", raw)
	}
	t.Logf("selected-page EXPLAIN: %s", raw)
}

func TestInspectionActionMetadataIndexedPage(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "o", ExperimentID: "action-plan"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, e := s.pool.Exec(ctx, `INSERT INTO agent_decisions(org,run,agent,decision,input,output,cursor,policy_revision) SELECT $1,$2,'a','d-'||n,'{}','{}',n,1 FROM generate_series(0,1999) n`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	if _, e := s.pool.Exec(ctx, `INSERT INTO proposed_actions(org,run,agent,decision,action,action_index,payload,state) SELECT $1,$2,'a','d-'||n,'action-'||n,0,'{}','pending' FROM generate_series(0,1999) n`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	if _, e := s.pool.Exec(ctx, `ANALYZE agent_decisions; ANALYZE proposed_actions`); e != nil {
		t.Fatal(e)
	}
	var raw []byte
	if e := s.pool.QueryRow(ctx, `EXPLAIN(ANALYZE,FORMAT JSON,BUFFERS) `+actionMetadataSQL, k.OrganizationID, k.ExperimentID, "a", 32000, 5).Scan(&raw); e != nil {
		t.Fatal(e)
	}
	var plans []map[string]any
	if e := json.Unmarshal(raw, &plans); e != nil {
		t.Fatal(e)
	}
	var inspect func(map[string]any)
	inspect = func(n map[string]any) {
		if n["Relation Name"] == "agent_decisions" || n["Relation Name"] == "proposed_actions" {
			if rows, ok := n["Actual Rows"].(float64); ok && rows > 32 {
				t.Fatalf("action page scanned history: %s", raw)
			}
		}
		if children, ok := n["Plans"].([]any); ok {
			for _, child := range children {
				inspect(child.(map[string]any))
			}
		}
	}
	inspect(plans[0]["Plan"].(map[string]any))
	t.Logf("action selected-page EXPLAIN: %s", raw)
}

// A projection with a valid digest still needs a JSON object. A null value cannot hold action fields.
func TestNullInspectionProjection(t *testing.T) {
	raw := []byte("null")
	digest, empty := program.Digest(raw), program.Digest(nil)
	row := inspectionRow{Metadata: raw, MetadataDigest: &digest, SourceDigest: &empty, AuxDigest: &empty, Source: empty, Aux: empty}
	if _, ok := row.projection(); ok {
		t.Fatal("null projection passed")
	}
}

// A read can continue during close. Unknown phases cannot grant a read or a write.
func TestRetentionAccess(t *testing.T) {
	for _, phase := range []string{"open", "closing", "closed", "expiring", "retired", "unknown"} {
		if (retentionAccess(phase, true) == nil) != (phase == "open" || phase == "closing" || phase == "closed") ||
			(retentionAccess(phase, false) == nil) != (phase == "open") {
			t.Fatal(phase)
		}
	}
}
