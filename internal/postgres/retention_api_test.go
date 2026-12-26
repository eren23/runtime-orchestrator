package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestRetentionAPIAdminScopeMissingAndExpiredContent(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	now := time.Now().UTC()
	s.retentionClock = func() time.Time { return now }
	k := core.Scope{OrganizationID: "api-ret", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	a := artifactSetup(t, s, k, "a")
	if _, e := s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	finishRetentionAgent(t, s, a)
	fenceRetention(t, s, k)
	h := httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"admin": {OrganizationID: k.OrganizationID, Subject: "a", Role: httpapi.Admin}, "reader": {OrganizationID: k.OrganizationID, Subject: "r", Role: httpapi.Reader}, "operator": {OrganizationID: k.OrganizationID, Subject: "o", Role: httpapi.Operator}, "foreign": {OrganizationID: "foreign", Subject: "f", Role: httpapi.Admin}}))
	req := func(method, path, token, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	body := `{"operation_id":"close","idempotency_key":"close","kind":"close_for_retention","expected_revision":2,"payload":{"version":1}}`
	for _, role := range []string{"operator", "reader"} {
		if w := req("POST", "/v1/experiments/r/commands", role, body); w.Code != 403 {
			t.Fatal(role, w.Code, w.Body)
		}
	}
	if w := req("POST", "/v1/experiments/r/commands", "admin", body); w.Code != 202 {
		t.Fatal(w.Code, w.Body)
	}
	drainRetention(t, s, k, "closed")
	if w := req("GET", "/v1/experiments/r/retention", "foreign", ""); w.Code != 404 {
		t.Fatal(w.Code, w.Body)
	}
	w := req("GET", "/v1/experiments/r/retention", "reader", "")
	var st core.RetentionStatus
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &st) != nil || st.Phase != "closed" || st.CleanupPending || st.Scope != "application_sql_s3" {
		t.Fatal(w.Code, w.Body)
	}
	var artifact string
	if e := s.pool.QueryRow(ctx, `SELECT artifact FROM execution_artifacts`).Scan(&artifact); e != nil {
		t.Fatal(e)
	}
	// Corruption of a stored response after the close gives content_unavailable.
	// No workflow or provider can repair it in this schedule.
	if _, e := s.pool.Exec(ctx, `UPDATE execution_artifacts SET content='broken'::bytea`); e != nil {
		t.Fatal(e)
	}
	w = req("GET", "/v1/experiments/r/artifacts/"+artifact, "reader", "")
	if w.Code != 409 || !strings.Contains(w.Body.String(), "content_unavailable") {
		t.Fatal(w.Code, w.Body)
	}

	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: []byte(`{}`)}); e == nil {
		t.Fatal("old inbox identity accepted")
	}
}
