package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
)

// Intent: a step can trust the sender of a message without a check by its host.
// Precondition: agent b asks for the sender at its registration, or it does not. Agent x sends two messages to b.
// Fault: the API sends an event with the same kind and body. It also sends the second message before its dispatch, and the
// first one again after it. A worker changes the sender of the input.
// Witness: the inputs of three full steps of b, with the journal that the next step reads. Verdict: only the first message
// of x has a sender, only an agent that asked gets it, an input without a sender has no such field, and each changed
// sender is denied.
func TestMessageSenderComesFromTheDispatch(t *testing.T) {
	for asked, want := range map[bool]string{true: "x", false: ""} {
		t.Run(map[bool]string{true: "asked", false: "not asked"}[asked], func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			in, cfg, ref, _ := v2RuntimeInput(t, s)
			k, body := in.Scope, []byte(`{"producer":"x"}`)
			receiver := *in.Program
			receiver.MessageSender = asked
			b := registerProgress(t, s, k, "b", receiver)
			if _, err := s.GrantArtifactRead(ctx, k, "operator", execution.ReadGrant{Version: 1, OperationID: "grant-b", IdempotencyKey: "grant-b", ExpectedRevision: 1, AgentID: "b", Ref: ref, Allow: true}); err != nil {
				t.Fatal(err)
			}
			registerScript(t, s, k, "x", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "b", FromEvent: true}}})
			send := func(agent, id, kind string) {
				t.Helper()
				if _, err := s.AppendEvent(ctx, k, agent, execution.Submission{Version: 1, EventID: id, ExpectedRevision: 1, Kind: kind, Data: body}); err != nil {
					t.Fatal(err)
				}
			}
			send("b", "api", "message")
			send("x", "first", "start")
			send("x", "second", "start")
			x := activationFor(k, "x", 1)
			for cursor, early := range []bool{false, true} {
				decide(t, s, x)
				message := program.ActionID(program.DecisionID(x.ID(), uint64(cursor)), 0)
				if early {
					send("b", message, "message")
				}
				if _, err := s.DispatchAction(ctx, x); err != nil {
					t.Fatal(err)
				}
				send("b", message, "message")
			}
			for _, sender := range []string{"", want, ""} { // the event of the API, the first message, the second message
				next, err := s.NextInput(ctx, b)
				if err != nil || next.Input.Event.Kind != "message" || string(next.Input.Event.Data) != string(body) || next.Input.MessageSender != sender {
					t.Fatalf("sender %q, want %q: %v", next.Input.MessageSender, sender, err)
				}
				raw, err := s.runtimeInputBytes(ctx, next.Input)
				if err != nil {
					t.Fatal(err)
				}
				if step, _, err := inputbundle.DecodeStepV2(raw); err != nil || step.MessageSender != sender {
					t.Fatal("the runner got another sender", step.MessageSender, err)
				}
				field := `"MessageSender"` // An older runner refuses the name, also with an empty value.
				if sender != "" {
					field += `:"x"`
				}
				if strings.Contains(string(runtimewire.InputBytes(next.Input)), field) != (sender != "") {
					t.Fatal("the input of the step has another field", sender)
				}
				for _, wrong := range []string{"", "a", "x"} {
					changed := next.Input
					changed.MessageSender = wrong
					if _, err = s.runtimeInputBytes(ctx, changed); wrong != sender && !errors.Is(err, core.ErrDenied) {
						t.Fatalf("sender %q accepted for %q: %v", wrong, sender, err)
					}
				}
				attempt, err := s.admitRuntime(ctx, next.Input, cfg)
				if err != nil {
					t.Fatal(err)
				}
				out := program.Output{Version: 2, State: []byte(`{}`)}
				result := runtimewire.Result{StepVersion: 2, State: "completed", Output: runtimewire.OutputBytes(out)}
				result.OutputDigest = program.Digest(result.Output)
				raw, _ = json.Marshal(result)
				if _, err = s.pool.Exec(ctx, `UPDATE runtime_attempts SET result=$1,state='result' WHERE attempt=$2`, raw, attempt.Attempt); err != nil {
					t.Fatal(err)
				}
				if _, err = s.RecordDecision(ctx, next.Input, out); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}
