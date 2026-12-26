package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAgentCatalogBoundedScopedMetadata(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	for _, id := range []string{"b", "a", "c"} {
		_, e := s.RegisterAgent(ctx, k, execution.Registration{Version: 1, OperationID: id, IdempotencyKey: id, ExpectedRevision: 1, AgentID: id, InitialState: []byte(`{"secret":"private"}`), Program: program.Script{Version: "scripted/v1", CopyEvent: true}})
		if e != nil {
			t.Fatal(e)
		}
	}
	h := httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"reader": {OrganizationID: "o", Subject: "s", Role: httpapi.Reader}, "foreign": {OrganizationID: "foreign", Subject: "s", Role: httpapi.Reader}}))
	for _, tc := range []struct {
		path, token string
		status      int
	}{{"/v1/experiments/r/agents?limit=2", "reader", 200}, {"/v1/experiments/r/agents?limit=101", "reader", 400}, {"/v1/experiments/r/agents?cursor=../x", "reader", 400}, {"/v1/experiments/r/agents", "foreign", 404}} {
		r := httptest.NewRequest("GET", tc.path, nil)
		r.Header.Set("Authorization", "Bearer "+tc.token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatal(tc, w.Code, w.Body.String())
		}
		if tc.status == 200 {
			var page execution.AgentPage
			if json.Unmarshal(w.Body.Bytes(), &page) != nil || len(page.Items) != 2 || page.Next != "b" {
				t.Fatal(w.Body.String())
			}
			if strings.Contains(w.Body.String(), "secret") || strings.Contains(w.Body.String(), `"state":`) {
				t.Fatal("content leaked", w.Body.String())
			}
		}
	}
	p, e := s.Agents(ctx, k, core.PageRequest{Limit: 2})
	if e != nil || len(p.Items) != 2 || p.Items[0].ID != "a" || p.Items[1].ID != "b" || p.Next != "b" {
		t.Fatal(p, e)
	}
	next, e := s.Agents(ctx, k, core.PageRequest{Limit: 2, Cursor: p.Next})
	if e != nil || len(next.Items) != 1 || next.Items[0].ID != "c" || next.Next != "" {
		t.Fatal(next, e)
	}
	if _, e = s.Agents(ctx, core.Scope{OrganizationID: "foreign", ExperimentID: "r"}, core.PageRequest{Limit: 2}); e != core.ErrNotFound {
		t.Fatal(e)
	}
	if _, e = s.Agents(ctx, k, core.PageRequest{Limit: 101}); e != core.ErrInvalid {
		t.Fatal(e)
	}
}
