package httpapi

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http/httptest"
	"testing"
)

func TestServerDerivedPrincipal(t *testing.T) {
	h := NewHandler(core.NewMemory(), NewDevelopmentAuthenticator(map[string]Principal{"t": {OrganizationID: "real", Subject: "s", Role: Reader}}))
	for _, tc := range []struct {
		path, token string
		status      int
	}{{"/v1/me", "t", 200}, {"/v1/me", "", 401}, {"/v1/me?organization_id=foreign", "t", 400}} {
		r := httptest.NewRequest("GET", tc.path, nil)
		r.Header.Set("Authorization", "Bearer "+tc.token)
		r.Header.Set("X-Organization-ID", "foreign")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatal(w.Code, w.Body.String())
		}
		if tc.status == 200 {
			var p map[string]any
			json.Unmarshal(w.Body.Bytes(), &p)
			if p["organization_id"] != "real" || p["role"] != "reader" {
				t.Fatal(p)
			}
		}
	}
}
func TestPublicDecisionProjection(t *testing.T) {
	d := execution.Decision{ID: "d", Input: program.Input{AgentID: "a", Event: program.Event{ID: "e", Kind: "start", Data: json.RawMessage(`{"x":1}`)}}, Output: program.Output{State: json.RawMessage(`{}`), Actions: []program.Action{{ID: "m", Kind: "message", Recipient: "b", Message: json.RawMessage(`{"hello":true}`)}, {ID: "f", Kind: "artifact", Artifact: &program.Artifact{ID: "f", Digest: "hash", Size: 3}}}}}
	b, e := json.Marshal(publicDecision(d))
	if e != nil {
		t.Fatal(e)
	}
	var out map[string]any
	json.Unmarshal(b, &out)
	input := out["input"].(map[string]any)
	event := input["event"].(map[string]any)
	if input["agent_id"] != "a" || event["event_id"] != "e" || event["kind"] != "start" {
		t.Fatal(string(b))
	}
	actions := out["output"].(map[string]any)["actions"].([]any)
	if actions[0].(map[string]any)["action_id"] != "m" || actions[1].(map[string]any)["artifact"].(map[string]any)["sha256"] != "hash" {
		t.Fatal(string(b))
	}
	for _, key := range []string{"Program", "Scope", "Event", "Actions"} {
		if _, ok := input[key]; ok {
			t.Fatal("internal encoding leaked", key)
		}
	}
}

func TestRuntimePublicBudgetDoesNotRewriteStoredBudget(t *testing.T) {
	p := runtimewire.Pool{Maximum: core.Budget{Tokens: 2, Micros: 3}}
	raw, _ := json.Marshal(p)
	view, _ := json.Marshal(publicPool(p))
	if !bytes.Contains(raw, []byte(`"Tokens":2`)) || !bytes.Contains(view, []byte(`"tokens":2`)) || bytes.Contains(view, []byte(`"Tokens"`)) {
		t.Fatal(string(raw), string(view))
	}
}
