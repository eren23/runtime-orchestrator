package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestV2ActionProjectionPublicationDeliveryScopeAndExpiry(t *testing.T) {
	for _, disposition := range []string{"pending", "delivered", "undeliverable"} {
		t.Run(disposition, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			in, cfg, _, a := v2RuntimeInput(t, s)
			out := recordV2Artifact(t, s, in, cfg)
			if _, err := s.DispatchAction(ctx, a); err != nil {
				t.Fatal(err)
			}
			if disposition == "undeliverable" {
				if _, err := s.pool.Exec(ctx, `UPDATE agent_states SET status='finished' WHERE agent=$1`, in.AgentID); err != nil {
					t.Fatal(err)
				}
			}
			if disposition != "pending" {
				if err := s.DrainPublicationReceipts(ctx); err != nil {
					t.Fatal(err)
				}
			}
			h := httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"reader": {OrganizationID: "org", Subject: "operator", Role: httpapi.Reader}, "foreign": {OrganizationID: "other", Subject: "other", Role: httpapi.Reader}}))
			read := func(token string) *httptest.ResponseRecorder {
				q := httptest.NewRequest("GET", "/v1/experiments/r/agents/a/actions/"+out.Actions[0].ID, nil)
				q.Header.Set("Authorization", "Bearer "+token)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, q)
				return w
			}
			response := read("reader")
			if response.Code != 200 {
				t.Fatal(response.Code, response.Body.String())
			}
			var body struct {
				Publication struct {
					State    string         `json:"state"`
					Receipt  map[string]any `json:"receipt"`
					Delivery map[string]any `json:"delivery"`
				} `json:"artifact_publication"`
			}
			if json.Unmarshal(response.Body.Bytes(), &body) != nil || body.Publication.State != "published" || body.Publication.Receipt["decision_id"] != in.DecisionID || body.Publication.Delivery["state"] != disposition {
				t.Fatal("missing accurate publication projection", response.Body.String())
			}
			if disposition == "pending" && (body.Publication.Delivery["automatic_attempts"] != float64(0) || body.Publication.Delivery["maximum_attempts"] != float64(16) || body.Publication.Delivery["deadline"] == nil) {
				t.Fatal("missing finite delivery state", response.Body.String())
			}
			metadata, _ := json.Marshal(body.Publication)
			for _, forbidden := range []string{"content", "object_key", "version_id", "Credential", "endpoint"} {
				if strings.Contains(string(metadata), forbidden) {
					t.Fatal("private metadata leaked", forbidden)
				}
			}
			if denied := read("foreign"); denied.Code != 404 {
				t.Fatal("foreign disclosure", denied.Code)
			}
			if _, err := s.pool.Exec(ctx, `UPDATE experiments SET retention_phase='retired' WHERE org=$1 AND id=$2`, in.Scope.OrganizationID, in.Scope.ExperimentID); err != nil {
				t.Fatal(err)
			}
			if expired := read("reader"); expired.Code != 410 {
				t.Fatal("expired disclosure", expired.Code, expired.Body.String())
			}
		})
	}
}
