package program

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"strings"
	"testing"
)

func TestScriptedContractAndBounds(t *testing.T) {
	in := Input{Version: 1, ProgramDigest: strings.Repeat("a", 64), ProgramVersion: "scripted/v1", ActivationGeneration: 1, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", ActivationID: "activation", DecisionID: "decision", Event: Event{ID: "event", Data: json.RawMessage(`{"ok":true}`)}, State: json.RawMessage(`{}`), PolicyRevision: 1, CellID: "local", RoutingGeneration: 1}
	out, e := (Scripted{}).Step(context.Background(), in)
	if e != nil || string(out.State) != `{"ok":true}` {
		t.Fatal(out, e)
	}
	in.Event.Data = make([]byte, 65537)
	if _, e = (Scripted{}).Step(context.Background(), in); e == nil {
		t.Fatal("unbounded accepted")
	}
}
func TestActionBounds(t *testing.T) {
	out := Output{State: json.RawMessage(`{}`), Actions: []Action{{ID: "x", Kind: "shell"}}}
	if out.Validate() == nil {
		t.Fatal("host execution allowed")
	}
	out.Actions = []Action{{ID: "x", Kind: "message", Recipient: "a", Message: json.RawMessage(`{}`)}, {ID: "x", Kind: "message", Recipient: "a", Message: json.RawMessage(`{}`)}}
	if out.Validate() == nil {
		t.Fatal("duplicate identity")
	}
}
