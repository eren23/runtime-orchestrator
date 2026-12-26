package program

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"strings"
	"testing"
)

func TestDeclarativeScript(t *testing.T) {
	s := Script{Version: "scripted/v1", CopyEvent: true, Actions: []Instruction{{Kind: "message", Recipient: "b", FromEvent: true}, {Kind: "artifact", MediaType: "application/json", FromEvent: true}, {Kind: "finish"}}}
	in := Input{Version: 1, ProgramDigest: strings.Repeat("a", 64), ProgramVersion: "scripted/v1", ActivationGeneration: 1, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", ActivationID: "activation", DecisionID: "decision", Event: Event{ID: "event", Data: json.RawMessage(`{"ok":true}`)}, State: json.RawMessage(`{}`), PolicyRevision: 1, CellID: "local", RoutingGeneration: 1}
	in.Program = &s
	out, e := (Scripted{}).Step(context.Background(), in)
	if e != nil || string(out.State) != string(in.Event.Data) || len(out.Actions) != 3 {
		t.Fatal(out, e)
	}
	if string(out.Actions[0].Message) != string(in.Event.Data) || string(out.Actions[1].Content) != string(in.Event.Data) {
		t.Fatal(out)
	}
	if out.Actions[1].MediaType != "application/json" {
		t.Fatal(out)
	}
	s.Actions[0].Kind = "shell"
	if s.Validate() == nil {
		t.Fatal("unsafe action accepted")
	}
	s.Actions = []Instruction{{Kind: "message", Recipient: "b", Message: json.RawMessage(`{}`), FromEvent: true}}
	if s.Validate() == nil {
		t.Fatal("ambiguous source accepted")
	}
}
