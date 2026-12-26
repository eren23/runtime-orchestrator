package httpapi

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"net/http/httptest"
	"testing"
)

func TestV2RegistrationEncodedLimitKeepsV1Limit(t *testing.T) {
	manifest := []byte(`{"version":1,"application":"a","application_version":"1","instructions":"","files":[]}`)
	manifest = append(manifest, bytes.Repeat([]byte(" "), 65536-len(manifest))...)
	registration := execution.Registration{Version: 1, OperationID: "op", IdempotencyKey: "key", ExpectedRevision: 1, AgentID: "a", Program: program.Script{Version: "oci-step/v2", InputManifest: manifest}, InitialState: append([]byte(`"`), append(bytes.Repeat([]byte("s"), 32766), '"')...)}
	raw, _ := json.Marshal(registration)
	raw = append(raw, bytes.Repeat([]byte(" "), (128<<10)+1-len(raw))...)
	if len(raw) <= 128<<10 {
		t.Fatal("fixture did not exceed legacy limit")
	}
	var decoded execution.Registration
	if err := decode(httptest.NewRecorder(), httptest.NewRequest("POST", "/", bytes.NewReader(raw)), &decoded); err != nil {
		t.Fatal("legal v2 encoded fields rejected", err)
	}
	registration.Program.Version = "oci-step/v1"
	registration.Program.InputManifest = nil
	raw, _ = json.Marshal(registration)
	raw = append(raw, bytes.Repeat([]byte(" "), (128<<10)+1-len(raw))...)
	if err := decode(httptest.NewRecorder(), httptest.NewRequest("POST", "/", bytes.NewReader(raw)), &decoded); err == nil {
		t.Fatal("v1 encoded ceiling changed")
	}
}
