package postgres

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
)

// Positive four-action grant remains immutable; only a fresh public event after
// the typed reduction receives3. Independent SQL witnesses both grants/inputs.
func TestCampaignFreshActionLimitPublicBoundary(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	scope := core.Scope{OrganizationID: "org", ExperimentID: "limit"}
	limits := execution.DefaultLimits()
	limits.Fanout = 4
	if _, err := s.CreateExecution(ctx, scope, core.Budget{}, limits); err != nil {
		t.Fatal(err)
	}
	actions := []program.Instruction{}
	for i := 0; i < 4; i++ {
		actions = append(actions, program.Instruction{Kind: "artifact", Content: []byte(`{}`), MediaType: "application/json"})
	}
	registerScript(t, s, scope, "probe", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: actions})
	handler := httptest.NewServer(httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"fixture": {OrganizationID: "org", Subject: "writer", Role: httpapi.Admin}})))
	defer handler.Close()
	call := func(path, body string) {
		t.Helper()
		request, _ := http.NewRequestWithContext(ctx, "POST", handler.URL+"/v1/experiments/limit/"+path, strings.NewReader(body))
		request.Header.Set("Authorization", "Bearer fixture")
		res, err := handler.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, _ := io.ReadAll(res.Body)
		if res.StatusCode != 202 {
			t.Fatal(res.StatusCode, string(raw))
		}
	}
	call("agents/probe/events", `{"version":1,"event_id":"positive","expected_revision":1,"kind":"probe","data":{}}`)
	activation := activationFor(scope, "probe", 1)
	first, err := s.NextInput(ctx, activation)
	if err != nil {
		t.Fatal(err)
	}
	output, err := (program.Scripted{}).Step(ctx, first.Input)
	if err != nil {
		t.Fatal(err)
	}
	for i := range output.Actions {
		output.Actions[i].ID = program.ActionID(first.Input.DecisionID, i)
	}
	if _, err = s.RecordDecision(ctx, first.Input, output); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if _, err = s.DispatchAction(ctx, activation); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = s.NextInput(ctx, activation); err != nil {
		t.Fatal(err)
	}
	call("commands", `{"operation_id":"reduce","idempotency_key":"reduce","expected_revision":1,"kind":"update","payload":{"schema_version":1,"type":"policy.patch","limits":{"max_actions_per_step":3}}}`)
	call("agents/probe/events", `{"version":1,"event_id":"negative","expected_revision":2,"kind":"probe","data":{}}`)
	second, err := s.NextInput(ctx, activationFor(scope, "probe", 2))
	if err != nil {
		t.Fatal(err)
	}
	output, err = (program.Scripted{}).Step(ctx, second.Input)
	if err != nil {
		t.Fatal(err)
	}
	for i := range output.Actions {
		output.Actions[i].ID = program.ActionID(second.Input.DecisionID, i)
	}
	if _, err = s.RecordDecision(ctx, second.Input, output); !errors.Is(err, core.ErrExhausted) {
		t.Fatal("new grant fanout bypass", err)
	}
	var before, after int
	var inputs int
	if err = s.pool.QueryRow(ctx, `SELECT (SELECT (convert_from(limits,'UTF8')::jsonb->>'max_actions_per_step')::int FROM agent_step_grants WHERE decision=$1),(SELECT (convert_from(limits,'UTF8')::jsonb->>'max_actions_per_step')::int FROM agent_step_grants WHERE decision=$2),(SELECT count(*) FROM agent_decisions)`, first.Input.DecisionID, second.Input.DecisionID).Scan(&before, &after, &inputs); err != nil {
		t.Fatal(err)
	}
	if before != 4 || after != 3 || first.Input.PolicyRevision != 1 || second.Input.PolicyRevision != 2 || inputs != 1 {
		t.Fatal(before, after, inputs, first.Input.PolicyRevision, second.Input.PolicyRevision)
	}
	t.Log("public positive4/new negative4; persisted grants4->3; original grant unchanged; policy revisions1->2; negative decision not committed")
}
