package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestAttemptInspectionScopeAndEmptyControl(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Micros: 20})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	v, e := s.AttemptMetadata(ctx, k, "a", "runtime", "", 20, "")
	if e != nil || len(v) != 0 {
		t.Fatal(v, e)
	}
	k.OrganizationID = "foreign"
	if _, e = s.AttemptMetadata(ctx, k, "a", "runtime", "", 20, ""); e == nil {
		t.Fatal("foreign scope")
	}
}

func TestClosedEvidenceSurvivesProviderSchema(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "retention", ExperimentID: "provider-upgrade"}
	s.Create(ctx, k, core.Budget{})
	a := artifactSetup(t, s, k, "a")
	if _, e := s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	finishRetentionAgent(t, s, a)
	if _, e := s.pool.Exec(ctx, `INSERT INTO runtime_attempts(org,run,agent,decision,cursor,attempt,input,placement,state,object,result,cleanup,released) VALUES($1,$2,'a','old-decision',99,'old-attempt','{}','{}','result','{"Binding":{"UID":"old"}}','{}','confirmed',true)`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	fenceRetention(t, s, k)
	if _, e := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, k, "closed")
	var before, after string
	s.pool.QueryRow(ctx, `SELECT row_to_json(t)::text FROM runtime_attempts t WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&before)
	if e := s.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	s.pool.QueryRow(ctx, `SELECT row_to_json(t)::text FROM runtime_attempts t WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&after)
	if before != after {
		t.Fatal("retained row encoding changed")
	}
	if e := s.checkRetainedContent(ctx, k, 8, []string{"a", "old-decision"}); e != nil {
		t.Fatal(e)
	}
	st, e := s.Retention(ctx, k)
	if e != nil || !st.ReplayAvailable {
		t.Fatal(st, e)
	}
}

func TestPendingArtifactPublicationMetadataIsPrivateAndScoped(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{})
	artifactSetup(t, s, k, "a")
	actions, e := s.Actions(ctx, k, "a", 0, 10)
	if e != nil || len(actions) != 1 {
		t.Fatal(actions, e)
	}
	id := actions[0].ID
	// A pending publication row of the removed S3 store. No code writes one now; the view still reads them.
	if _, e = s.pool.Exec(ctx, `INSERT INTO artifact_publications(org,run,agent,action,object_key,digest,size,content,activation,proposal_digest) VALUES($1,$2,'a',$3,'legacy-key','digest',0,'','{}','digest')`, k.OrganizationID, k.ExperimentID, id); e != nil {
		t.Fatal(e)
	}
	h := httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"good": {OrganizationID: "org", Subject: "reader", Role: httpapi.Reader}, "foreign": {OrganizationID: "foreign", Subject: "reader", Role: httpapi.Reader}}))
	for token, want := range map[string]int{"good": 200, "foreign": 404} {
		q := httptest.NewRequest("GET", "/v1/experiments/run/agents/a/actions/"+id, nil)
		q.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, q)
		if w.Code != want {
			t.Fatal(w.Code, w.Body.String())
		}
		if want == 200 {
			var body map[string]any
			json.Unmarshal(w.Body.Bytes(), &body)
			m := body["artifact_publication"].(map[string]any)
			if m["state"] != "reserved" || m["held"] != true || m["staged"] != true {
				t.Fatal(m)
			}
			proposal := body["proposal"].(map[string]any)
			if _, exists := proposal["content"]; exists {
				t.Fatal("pending bytes disclosed")
			}
			for _, key := range []string{"object_key", "version_id", "bucket", "endpoint", "SecretKey"} {
				if strings.Contains(w.Body.String(), key) {
					t.Fatal("private storage metadata", key)
				}
			}
		}
	}
}
