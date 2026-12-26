package inputbundle

import (
	"bytes"
	"cmp"
	"encoding/json"
	"os"
	"os/exec"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// Real Go manifest validation and child wire encoding feed the Python SDK.
// This is codec interoperability, not a process/isolation qualification.
func TestPythonStepInputAcceptsServerOptionalManifestForms(t *testing.T) {
	type fixture struct {
		Wire, Manifest []byte
		Instructions   string
		Files          int
	}
	var fixtures []fixture
	add := func(raw []byte) {
		t.Helper()
		manifest, err := DecodeInputManifest(raw)
		if err != nil {
			t.Fatal("server rejected fixture", string(raw), err)
		}
		in := program.Input{Version: 2, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", ActivationID: "act", DecisionID: "d", ProgramDigest: program.Digest(nil), ProgramVersion: "oci-step/v2", ActivationGeneration: 1, PolicyRevision: 1, RoutingGeneration: 1, CellID: "c", State: []byte(` {"instructions":null} `), Event: program.Event{ID: "e", Kind: "ordinary", Data: []byte(" {\"files\":null,\"n\":9007199254740993,\"u\":\"π\"}\n")}, InputManifest: raw}
		if err = in.Validate(); err != nil {
			t.Fatal(err)
		}
		fixtures = append(fixtures, fixture{Wire: runtimewire.InputBytes(in), Manifest: raw, Instructions: manifest.Instructions, Files: len(manifest.Files)})
	}
	for _, instructions := range []string{"", `,"instructions":null`, `,"instructions":""`, `,"instructions":"read π"`} {
		for _, files := range []string{"", `,"files":null`, `,"files":[]`} {
			add([]byte(" \n" + `{"version":1,"application":"a","application_version":"1"` + instructions + files + "} \n"))
		}
	}
	// Actual Go zero-value slice marshals as null; its exact encoding must work too.
	raw, err := json.Marshal(InputManifest{Version: 1, Application: "a", ApplicationVersion: "1"})
	if err != nil {
		t.Fatal(err)
	}
	add(raw)
	// An omitted instruction field must not bypass validation of a populated ref.
	add([]byte(`{"version":1,"application":"a","application_version":"1","files":[{"path":"x","ref":{"version":1,"artifact_id":"input-x","sha256":"` + program.Digest([]byte("x")) + `","size":1,"media_type":"text/plain"}}]}`))
	raw, err = json.Marshal(fixtures)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(cmp.Or(os.Getenv("PYTHON"), "python3"), "-c", `import base64, json, sys
from runtime_orchestrator.authoring import StepInput, encode_output
for fixture in json.load(sys.stdin):
    wire = base64.b64decode(fixture['Wire'])
    original = base64.b64decode(fixture['Manifest'])
    step = StepInput.decode(wire)
    assert step.manifest['instructions'] == fixture['Instructions']
    assert len(step.manifest['files']) == fixture['Files']
    assert base64.b64decode(step.input['InputManifest']) == original
    assert step.state_bytes == b' {"instructions":null} '
    assert step.state['instructions'] is None and step.event['files'] is None
    assert step.event['n'] == 9007199254740993 and step.event['u'] == 'π'
    assert step.event_bytes == base64.b64decode(json.loads(wire)['Event'])
    output = json.loads(encode_output(step.state_bytes, [], next_input_manifest=original))
    assert base64.b64decode(output['Output']['next_input_manifest']) == original
`)
	cmd.Env = append(os.Environ(), "PYTHONPATH=../../sdk/python", "PYTHONDONTWRITEBYTECODE=1")
	cmd.Stdin = bytes.NewReader(raw)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("Go-to-Python: %v\n%s", err, output)
	}
}
