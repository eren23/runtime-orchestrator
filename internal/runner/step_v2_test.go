package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestV2RunnerRejectsMalformedBundleBeforeLauncher(t *testing.T) {
	l := &launcher{}
	key := []byte("01234567890123456789012345678901")
	server, err := New(t.TempDir(), runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "attempt", UID: "uid"}, key, l, 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	http := httptest.NewServer(server)
	defer http.Close()
	client := runtimewire.Client{URL: http.URL, HTTP: http.Client(), Key: key}
	req := runtimewire.ExecuteRequest{StepVersion: 2, Binding: server.Identity(), Input: []byte(`{"StepVersion":2,"Input":"e30=","Bundle":"e30="}`), OutputLimit: program.MaxOutputV2, Deadline: time.Now().Add(time.Minute)}
	req.Digest = program.Digest(req.Input)
	if _, err = client.Call(context.Background(), "Execute", req); err == nil || l.calls != 0 {
		t.Fatal("unvalidated input launched", err, l.calls)
	}
	manifest := []byte(`{"version":1,"application":"a","application_version":"1","instructions":"","files":[]}`)
	in := program.Input{Version: 2, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", ActivationID: "act", DecisionID: "d", ProgramDigest: program.Digest(nil), ProgramVersion: "oci-step/v2", ActivationGeneration: 1, PolicyRevision: 1, RoutingGeneration: 1, CellID: "c", Event: program.Event{ID: "e", Kind: "event", Data: []byte(`{}`)}, State: []byte(`{}`), InputManifest: manifest}
	// Construct signed raw envelopes without the trusted encoder's validation.
	for _, field := range []string{"state", "event"} {
		bad := in
		if field == "state" {
			bad.State = append([]byte(`"`), append(bytes.Repeat([]byte("x"), program.MaxStateV2-1), '"')...)
		} else {
			bad.Event.Data = append([]byte(`"`), append(bytes.Repeat([]byte("x"), program.MaxEventV2-1), '"')...)
		}
		bundle, _ := json.Marshal(inputbundle.InputBundle{Manifest: manifest, Files: []inputbundle.ResolvedInputFile{}})
		req.Input, _ = json.Marshal(runtimewire.StepEnvelopeV2{StepVersion: 2, Input: runtimewire.InputBytes(bad), Bundle: bundle})
		req.Digest = program.Digest(req.Input)
		if _, err = client.Call(context.Background(), "Execute", req); err == nil || l.calls != 0 {
			t.Fatal("oversized signed "+field+" launched", err, l.calls)
		}
	}
	req.Input, err = inputbundle.StepBytesV2(in, inputbundle.InputBundle{Manifest: manifest, Files: []inputbundle.ResolvedInputFile{}})
	if err != nil {
		t.Fatal(err)
	}
	req.Digest = program.Digest(req.Input)
	if _, err = client.Call(context.Background(), "Execute", req); err != nil || l.calls != 1 {
		t.Fatal("legal v2 denied", err, l.calls)
	}
}

func TestDiscoveryRetainsLegacyEnvelopeBound(t *testing.T) {
	key := []byte("01234567890123456789012345678901")
	server, err := New(t.TempDir(), runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "attempt", UID: "uid"}, key, &launcher{}, 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	digest := program.Digest(nil)
	server.BindDiscovery(digest)
	binding := server.Identity()
	binding.Incarnation = ""
	binding.BootID = ""
	raw, _ := json.Marshal(runtimewire.DiscoveryRequest{Binding: binding, Digest: digest})
	raw = append(raw, bytes.Repeat([]byte(" "), runtimewire.MaxEnvelope+1-len(raw))...)
	q := httptest.NewRequest(http.MethodPost, "/v1/Discover", bytes.NewReader(raw))
	expires := time.Now().Add(30 * time.Second).Format(time.RFC3339Nano)
	q.Header.Set("X-Attempt-Expires", expires)
	q.Header.Set("Authorization", "Attempt "+runtimewire.Signature(key, "Discover", raw, expires))
	w := httptest.NewRecorder()
	server.ServeHTTP(w, q)
	if w.Code != http.StatusForbidden {
		t.Fatal("v1 discovery limit relaxed", w.Code)
	}
}
