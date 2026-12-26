package execution

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"testing"
)

func v2InputFixture() (program.Input, inputbundle.InputBundle) {
	manifest := []byte(` {"version":1,"application":"a","application_version":"1","instructions":"","files":[]}`)
	in := program.Input{Version: 2, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", ActivationID: "act", DecisionID: "d", ProgramDigest: program.Digest(nil), ProgramVersion: "oci-step/v2", ActivationGeneration: 1, PolicyRevision: 1, RoutingGeneration: 1, CellID: "c", Event: program.Event{ID: "e", Kind: "ordinary", Data: []byte(" {\"n\":9007199254740993,\"u\":\"π\"}\n")}, State: []byte(" {}\n"), InputManifest: manifest}
	return in, inputbundle.InputBundle{Manifest: manifest, Files: []inputbundle.ResolvedInputFile{}}
}
func TestStepV2PreservesSelectedManifestAndRejectsTamper(t *testing.T) {
	in, bundle := v2InputFixture()
	raw, err := inputbundle.StepBytesV2(in, bundle)
	if err != nil {
		t.Fatal(err)
	}
	got, resolved, err := inputbundle.DecodeStepV2(raw)
	if err != nil || !bytes.Equal(got.Event.Data, in.Event.Data) || !bytes.Equal(resolved.Manifest, in.InputManifest) {
		t.Fatal("exact v2", err)
	}
	var envelope runtimewire.StepEnvelopeV2
	if json.Unmarshal(raw, &envelope) != nil {
		t.Fatal("decode")
	}
	bundle.Manifest = append(bundle.Manifest, ' ')
	envelope.Bundle, _ = json.Marshal(bundle)
	bad, _ := json.Marshal(envelope)
	if _, _, err := inputbundle.DecodeStepV2(bad); err == nil {
		t.Fatal("unbound manifest accepted")
	}
}
