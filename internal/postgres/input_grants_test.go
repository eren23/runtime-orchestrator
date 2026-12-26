package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"testing"
)

func TestInputGrantHTTPRetainsAuthenticatedProvenance(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	req := inputHTTP(t, s)
	code, b := req("POST", "artifacts", "writer", inputBody("upload", []byte("shared")))
	var status execution.InputStatus
	if code != 202 || json.Unmarshal(b, &status) != nil {
		t.Fatal(code, string(b))
	}
	body := map[string]any{"version": 1, "operation_id": "grant", "idempotency_key": "grant", "expected_revision": 1, "agent_id": "a", "ref": status.Ref, "allow": true}
	code, first := req("POST", "artifact-read-grants", "writer", body)
	if code != 202 {
		t.Fatalf("grant acceptance: %d %s", code, first)
	}
	if _, e := s.pool.Exec(ctx, `UPDATE experiments SET revision=2`); e != nil {
		t.Fatal(e)
	}
	code, b = req("POST", "artifact-read-grants", "writer", body)
	if code != 202 || string(b) != string(first) {
		t.Fatal("grant retry", code, string(b))
	}
	body["allow"] = false
	if code, _ = req("POST", "artifact-read-grants", "writer", body); code != 409 {
		t.Fatal("grant identity conflict", code)
	}
	if code, _ = req("POST", "artifact-read-grants", "reader", body); code != 403 {
		t.Fatal(code)
	}
	if code, _ = req("POST", "artifact-read-grants", "foreign", body); code != 404 {
		t.Fatal(code)
	}
	var actor string
	if e := s.pool.QueryRow(ctx, `SELECT actor FROM artifact_read_grants`).Scan(&actor); e != nil || actor != "authenticated-uploader" {
		t.Fatal(actor, e)
	}
}

func TestClosedRunKeepsInput(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	req := inputHTTP(t, s)
	code, b := req("POST", "artifacts", "writer", inputBody("upload", []byte("retained")))
	var status execution.InputStatus
	if code != 202 || json.Unmarshal(b, &status) != nil {
		t.Fatal(code, string(b))
	}
	fenceRetention(t, s, k)
	if _, e := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, k, "closed")
	code, b = req("GET", "artifacts/"+status.Ref.ID, "reader", nil)
	if code != 200 {
		t.Fatalf("retained input lost: %d %s", code, b)
	}
}
