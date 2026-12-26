package inputbundle

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"testing"
)

func TestV2SimultaneousLegalFieldsFitEveryEncodedLayer(t *testing.T) {
	raw := []byte(`{"version":1,"application":"a","application_version":"1","instructions":"","files":[]}`)
	raw = append(raw, bytes.Repeat([]byte(" "), 65536-len(raw))...)
	id := string(bytes.Repeat([]byte("<"), 128))
	state := append([]byte(`"`), append(bytes.Repeat([]byte("<"), 32766), '"')...)
	event := append([]byte(`"`), append(bytes.Repeat([]byte("<"), 8190), '"')...)
	in := program.Input{Version: 2, Scope: core.Scope{OrganizationID: id, ExperimentID: id}, AgentID: id, ActivationID: id, DecisionID: id, ProgramVersion: "oci-step/v2", ProgramDigest: program.Digest(nil), ActivationGeneration: 1, PolicyRevision: 1, RoutingGeneration: 1, CellID: id, State: state, Event: program.Event{ID: id, Kind: "message", Data: event}, MessageSender: id, InputManifest: raw, Program: &program.Script{Version: "oci-step/v2", InputManifest: raw, MessageSender: true}}
	request, err := StepBytesV2(in, InputBundle{Manifest: raw, Files: []ResolvedInputFile{}})
	if err != nil {
		t.Fatal(err)
	}
	outer, _ := json.Marshal(runtimewire.ExecuteRequest{StepVersion: 2, Input: request, OutputLimit: program.MaxOutputV2})
	if len(request) > runtimewire.MaxStepV2 || len(outer) > runtimewire.MaxEnvelopeV2 {
		t.Fatal("derived request bound rejects legal fields")
	}
	output := program.AssignIdentities("decision", program.Output{Version: 2, State: state, NextInputManifest: raw, Actions: []program.Action{{Kind: "artifact", Content: bytes.Repeat([]byte("x"), 65536), MediaType: "text/plain", Artifact: &program.Artifact{Digest: program.Digest(bytes.Repeat([]byte("x"), 65536)), Size: 65536}}}})
	if err = output.Validate(); err != nil {
		t.Fatal(err)
	}
	wire := runtimewire.OutputBytes(output)
	result, _ := json.Marshal(runtimewire.Result{StepVersion: 2, Output: wire})
	if len(wire) > program.MaxOutputV2 || len(result) > runtimewire.MaxEnvelopeV2 {
		t.Fatal("derived result bound rejects legal fields")
	}
	if _, _, err = DecodeStepV2(bytes.Repeat([]byte(" "), runtimewire.MaxStepV2+1)); err == nil {
		t.Fatal("overlimit step accepted")
	}
}
