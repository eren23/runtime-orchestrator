package execution

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"go.temporal.io/sdk/converter"
	"testing"
)

type transportStore struct {
	RuntimeStore
	input    program.Input
	recorded program.Input
}

func (s *transportStore) NextInput(context.Context, Activation) (Next, error) {
	return Next{Input: s.input}, nil
}
func (s *transportStore) ReadDecision(context.Context, program.Input) (program.Output, bool, error) {
	return program.Output{}, false, nil
}
func (s *transportStore) RecordDecision(_ context.Context, in program.Input, out program.Output) (program.Output, error) {
	s.recorded = in
	return out, nil
}
func TestTemporalActivityBoundariesPreserveJSONBytes(t *testing.T) {
	p := program.Script{Version: "scripted/v1", CopyEvent: true}
	initial := json.RawMessage(`{ "initial": "<>&" }`)
	event := json.RawMessage(`{ "event": "<>&", "n": [ 1, 2 ] }`)
	s := &transportStore{input: program.Input{Version: 1, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", ActivationID: "activation", ActivationGeneration: 1, DecisionID: "decision", ProgramVersion: p.Version, ProgramDigest: p.Digest(), Program: &p, State: initial, Event: program.Event{ID: "e", Kind: "input", Data: event}, PolicyRevision: 1, CellID: "local", RoutingGeneration: 1}}
	activities := &Activities{Store: s}
	n, e := activities.ExecutionNext(context.Background(), Activation{})
	if e != nil {
		t.Fatal(e)
	}
	dc := converter.GetDefaultDataConverter()
	payload, e := dc.ToPayloads(n)
	if e != nil {
		t.Fatal(e)
	}
	var received Next
	if e = dc.FromPayloads(payload, &received); e != nil {
		t.Fatal(e)
	}
	payload, e = dc.ToPayloads(ProgressStepInput{Step: StepInput{Input: received.Input, StateBytes: received.StateBytes, EventBytes: received.EventBytes}})
	if e != nil {
		t.Fatal(e)
	}
	var step ProgressStepInput
	if e = dc.FromPayloads(payload, &step); e != nil {
		t.Fatal(e)
	}
	if _, e = activities.ExecutionDecideScheduled(context.Background(), step); e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(s.recorded.State, initial) || !bytes.Equal(s.recorded.Event.Data, event) {
		t.Fatal("Temporal byte identity changed", string(s.recorded.State), string(s.recorded.Event.Data))
	}
	if string(received.Input.State) != "null" || string(received.Input.Event.Data) != "null" {
		t.Fatal("raw data duplicated in wire envelope")
	}
}
