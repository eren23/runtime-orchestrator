package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"testing"
	"time"
)

func policyCommand(op string, rev uint64, payload string) core.Command {
	return core.Command{OperationID: op, IdempotencyKey: op, Kind: core.CommandUpdate, ExpectedRevision: rev, Payload: []byte(payload)}
}
func policyFixture(t *testing.T) (*Store, core.Scope) {
	t.Helper()
	s, _ := database(t)
	k := core.Scope{OrganizationID: "policy-org", ExperimentID: "policy-run"}
	if _, e := s.Create(context.Background(), k, core.Budget{Tokens: 10}); e != nil {
		t.Fatal(e)
	}
	return s, k
}

// Removing strict schema validation must leave a visible receipt/revision residue.
func TestPolicyStrictAtomicAndHistoricalReplay(t *testing.T) {
	s, k := policyFixture(t)
	ctx := context.Background()
	bad := []string{`{"schema_version":1,"type":"policy.patch","limits":{"per_agent_steps":0}}`, `{"schema_version":1,"type":"policy.patch","limits":{"max_agents":-1}}`, `{"schema_version":1,"type":"policy.patch","program":{}}`, `{"schema_version":1,"type":"policy.patch","url":"https://invalid.example"}`, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","role":"admin"}}`, `{}`, `{"arbitrary":true}`, `{"schema_version":2,"type":"policy.patch","pause_new_admission":true}`, `{"schema_version":1,"type":"policy.patch"}`, `{"schema_version":1,"type":"policy.patch","limits":{"tokens":1}}`, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true,"pause_new_admission":false}`, `{"schema_version":1,"type":"policy.patch","pause_new_admission":null}`}
	for _, b := range bad {
		if _, e := s.Accept(ctx, k, policyCommand("invalid", 1, b)); !errors.Is(e, core.ErrInvalid) {
			t.Fatalf("accepted invalid %s: %v", b, e)
		}
	}
	var rev, commands, outbox int
	if e := s.pool.QueryRow(ctx, `SELECT revision,(SELECT count(*) FROM commands),(SELECT count(*) FROM outbox) FROM experiments`).Scan(&rev, &commands, &outbox); e != nil || rev != 1 || commands != 0 || outbox != 0 {
		t.Fatal(rev, commands, outbox, e)
	}
	// Explicit historical fixture bypasses new acceptance, including pending delivery.
	old := policyCommand("historical", 1, `{}`)
	if _, e := s.pool.Exec(ctx, `INSERT INTO commands(org,run,operation,idempotency,kind,expected,payload,revision,state) VALUES($1,$2,'historical','historical','update',1,$3,2,'accepted');`, k.OrganizationID, k.ExperimentID, old.Payload); e != nil {
		t.Fatal(e)
	}
	if _, e := s.pool.Exec(ctx, `UPDATE experiments SET revision=2; INSERT INTO outbox(org,run,operation) SELECT org,run,operation FROM commands`); e != nil {
		t.Fatal(e)
	}
	if r, e := s.Accept(ctx, k, old); e != nil || r.Revision != 2 {
		t.Fatal(r, e)
	}
	claim, e := s.Claim(ctx, k, "legacy-worker", time.Now(), time.Minute)
	if e != nil || string(claim.Command.Payload) != "{}" {
		t.Fatal(claim, e)
	}
	for _, state := range []core.CommandState{core.Applied, core.Completed} {
		if e = s.Advance(ctx, k, "historical", state); e != nil {
			t.Fatal(e)
		}
	}
	historical, e := s.Receipt(ctx, k, "historical")
	if e != nil || historical.PolicyEffect != "legacy/no-policy-effect" {
		t.Fatal(historical, e)
	}
	current, e := s.Policy(ctx, k)
	if e != nil || current.Paused || current.Revision != 2 {
		t.Fatal(current, e)
	}
	old.Payload = []byte(`{ "x":1}`)
	if _, e := s.Accept(ctx, k, old); !errors.Is(e, core.ErrConflict) {
		t.Fatal(e)
	}
	good := policyCommand("pause", 2, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)
	r, e := s.Accept(ctx, k, good)
	if e != nil || r.Revision != 3 {
		t.Fatal(r, e)
	}
	if again, e := s.Accept(ctx, k, good); e != nil || again != r {
		t.Fatal(again, e)
	}
}

// An authority update must affect already recorded sends without deleting intent.
func TestPolicyRecipientRevocationAndPauseResume(t *testing.T) {
	s, k := policyFixture(t)
	ctx := context.Background()
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "b", FromEvent: true}}})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	sub := execution.Submission{Version: 1, EventID: "one", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{ "x" : "<>&" }`)}
	if _, e := s.AppendEvent(ctx, k, "a", sub); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	decide(t, s, a)
	if _, e := s.Accept(ctx, k, policyCommand("restrict", 1, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","recipients":[]}}`)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	acts, e := s.Actions(ctx, k, "a", 0, 10)
	if e != nil || len(acts) != 1 || acts[0].Status != "fenced" {
		t.Fatal(acts, e)
	}
	var n int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&n); e != nil || n != 1 {
		t.Fatal(n, e)
	}
	sub.ExpectedRevision = 2
	if _, e = s.AppendEvent(ctx, k, "b", sub); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Accept(ctx, k, policyCommand("pause", 2, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
		t.Fatal(e)
	}
	sub.EventID = "denied"
	sub.ExpectedRevision = 3
	if _, e = s.AppendEvent(ctx, k, "b", sub); !errors.Is(e, core.ErrDenied) {
		t.Fatal("paused admission", e)
	}
	if _, e = s.RegisterAgent(ctx, k, execution.Registration{Version: 1, OperationID: "paused-agent", IdempotencyKey: "paused-agent", ExpectedRevision: 3, AgentID: "paused-agent", Program: program.Script{Version: "scripted/v1", CopyEvent: true}, InitialState: json.RawMessage(`{}`)}); !errors.Is(e, core.ErrDenied) {
		t.Fatal("paused registration", e)
	}
	if _, e = s.Reserve(ctx, k, core.EffectRequest{OperationID: "paused-reserve", ExpectedRevision: 3, Maximum: core.Budget{Tokens: 1}}); !errors.Is(e, core.ErrDenied) {
		t.Fatal("paused runtime allocation reservation", e)
	}
	old := activationFor(k, "b", 1)
	next, e := s.NextInput(ctx, old)
	if e != nil || !next.Closed {
		t.Fatal("pause must retire generation preserving input", next, e)
	}
	observed, e := s.Agent(ctx, k, "b")
	if e != nil || observed.ObservedRevision != 3 {
		t.Fatal("pause boundary not observed", observed, e)
	}
	if _, e = s.ClaimActivation(ctx, "local", 1, "paused-worker", time.Second); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("paused claim", e)
	}
	if _, e = s.Accept(ctx, k, policyCommand("resume", 3, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)); e != nil {
		t.Fatal(e)
	}
	b, e := s.Agent(ctx, k, "b")
	if e != nil || b.Cursor != 0 || b.ActiveGeneration != 2 {
		t.Fatal(b, e)
	}
	if next, e = s.NextInput(ctx, old); e != nil || !next.Closed {
		t.Fatal(next, e)
	}
	decide(t, s, activationFor(k, "b", 2))
	b, e = s.Agent(ctx, k, "b")
	if e != nil || b.Cursor != 1 || string(b.State) != string(sub.Data) {
		t.Fatal(b, e)
	}
}

// An admitted grant survives payload/duration reductions: the decision that the
// agent evaluated before the limits patch commits inside the bounds of its grant,
// with the revision of its input. Fresh boundaries use the current cumulative cap.
func TestPolicyAdmittedGrantAndCumulativeLimit(t *testing.T) {
	s, k := policyFixture(t)
	ctx := context.Background()
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	for _, id := range []string{"one", "two", "three"} {
		if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: id, ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{"long":"state"}`)}); e != nil {
			t.Fatal(e)
		}
	}
	a := activationFor(k, "a", 1)
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	out, e := (program.Scripted{}).Step(ctx, n.Input)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.Accept(ctx, k, policyCommand("lower", 1, `{"schema_version":1,"type":"policy.patch","limits":{"per_agent_steps":1,"max_state_bytes":1,"duration_seconds":1}}`)); e != nil {
		t.Fatal(e)
	}
	// Force new admission deadline elapsed, while original grant remains valid.
	if _, e = s.pool.Exec(ctx, `UPDATE experiments SET execution_created_at=clock_timestamp()-interval '2 seconds'`); e != nil {
		t.Fatal(e)
	}
	if _, e = s.RecordDecision(ctx, n.Input, out); e != nil {
		t.Fatal("admitted grant was shrunk", e)
	}
	var decided uint64
	if e = s.pool.QueryRow(ctx, `SELECT policy_revision FROM agent_decisions WHERE agent='a'`).Scan(&decided); e != nil || decided != 1 {
		t.Fatal("the decision does not show the revision of its input", decided, e)
	}
	n, e = s.NextInput(ctx, a)
	if e != nil || !n.Closed {
		t.Fatal(n, e)
	}
	var cursor int
	if e = s.pool.QueryRow(ctx, `SELECT consumed_cursor FROM agent_states WHERE agent='a'`).Scan(&cursor); e != nil || cursor != 1 {
		t.Fatal(cursor, e)
	}
	if _, e = s.Accept(ctx, k, policyCommand("too-high", 2, `{"schema_version":1,"type":"policy.patch","limits":{"per_agent_steps":129}}`)); !errors.Is(e, core.ErrInvalid) {
		t.Fatal("ceiling", e)
	}
}

// A paused internal delivery must not change the execution status of a recipient
// that already owns an admitted, still-evaluating step.
func TestPolicyPausedMessageDoesNotInvalidateAdmittedRecipient(t *testing.T) {
	s, k := policyFixture(t)
	ctx := context.Background()
	for _, id := range []string{"a", "b"} {
		p := program.Script{Version: "scripted/v1", CopyEvent: true}
		if id == "a" {
			p.Actions = []program.Instruction{{Kind: "message", Recipient: "b", FromEvent: true}}
		}
		registerScript(t, s, k, id, p)
		if _, e := s.AppendEvent(ctx, k, id, execution.Submission{Version: 1, EventID: "initial", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)}); e != nil {
			t.Fatal(e)
		}
	}
	decide(t, s, activationFor(k, "a", 1))
	b := activationFor(k, "b", 1)
	if _, e := s.NextInput(ctx, b); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Accept(ctx, k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.DispatchAction(ctx, activationFor(k, "a", 1)); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, b)
	if e != nil || n.Closed {
		t.Fatal(n, e)
	}
	out, e := (program.Scripted{}).Step(ctx, n.Input)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.RecordDecision(ctx, n.Input, out); e != nil {
		t.Fatal("admitted recipient invalidated", e)
	}
}
func TestPolicyRolesAndAtomicTargetValidation(t *testing.T) {
	for _, tc := range []struct {
		name, patch               string
		message, artifact, finish string
	}{{"observer", `"role":"observer"`, "fenced", "delivered", "delivered"}, {"disabled", `"disabled":true`, "fenced", "fenced", "fenced"}, {"allowlist", `"recipients":["b"]`, "delivered", "delivered", "delivered"}} {
		t.Run(tc.name, func(t *testing.T) {
			s, k := policyFixture(t)
			ctx := context.Background()
			registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "b", FromEvent: true}, {Kind: "artifact", Content: []byte("x"), MediaType: "text/plain"}, {Kind: "finish"}}})
			registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
			if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)}); e != nil {
				t.Fatal(e)
			}
			a := activationFor(k, "a", 1)
			decide(t, s, a)
			// Mixed patch must roll back pause when its agent is absent. A recipient can be absent: see TestPolicyRecipientListCanNameALaterAgent.
			if _, e := s.Accept(ctx, k, policyCommand("foreign", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true,"agent":{"id":"foreign-agent","role":"observer","recipients":["a"]}}`)); !errors.Is(e, core.ErrNotFound) {
				t.Fatal(e)
			}
			x, e := s.Get(ctx, k)
			if e != nil || x.Paused || x.Revision != 1 {
				t.Fatal(x, e)
			}
			var residue int
			if e = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM commands)+(SELECT count(*) FROM outbox)+(SELECT count(*) FROM agent_states WHERE action_policy->>'role'='observer')`).Scan(&residue); e != nil || residue != 0 {
				t.Fatal("the refused mixed patch left a command, an outbox row or a role", residue, e)
			}
			if _, e = s.Accept(ctx, k, policyCommand("role", 1, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a",`+tc.patch+`}}`)); e != nil {
				t.Fatal(e)
			}
			for i := 0; i < 4; i++ {
				if _, e = s.DispatchAction(ctx, a); e != nil {
					t.Fatal(e)
				}
			}
			acts, e := s.Actions(ctx, k, "a", 0, 10)
			if e != nil || len(acts) != 3 || acts[0].Status != tc.message || acts[1].Status != tc.artifact || acts[2].Status != tc.finish {
				t.Fatal(acts, e)
			}
			var decisions int
			if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions); e != nil || decisions != 1 {
				t.Fatal(decisions, e)
			}
		})
	}
}
func TestPolicyLowerLoopPersistsUsageAndRestoresWithinCeiling(t *testing.T) {
	s, dsn := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "loop"}
	l := execution.DefaultLimits()
	l.Steps = 5
	if _, e := s.CreateExecution(ctx, k, core.Budget{}, l); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "a", FromEvent: true}, {Kind: "artifact", Content: []byte("xx"), MediaType: "text/plain"}}})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	for i := 0; i < 2; i++ {
		decide(t, s, a)
		for j := 0; j < 3; j++ {
			if _, e := s.DispatchAction(ctx, a); e != nil {
				t.Fatal(e)
			}
		}
	}
	if _, e := s.Accept(ctx, k, policyCommand("lower", 1, `{"schema_version":1,"type":"policy.patch","limits":{"per_agent_steps":1,"per_agent_artifact_bytes":1}}`)); e != nil {
		t.Fatal(e)
	}
	reopened, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, reopened)
	defer reopened.Close()
	n, e := reopened.NextInput(ctx, a)
	if e != nil || !n.Closed {
		t.Fatal(n, e)
	}
	g, e := reopened.Agent(ctx, k, "a")
	if e != nil || g.Cursor != 2 || g.NextSequence != 3 || g.RemainingSteps != 0 || g.RemainingArtifactBytes != 0 {
		t.Fatal(g, e)
	}
	if _, e = reopened.Accept(ctx, k, policyCommand("restore", 2, `{"schema_version":1,"type":"policy.patch","limits":{"per_agent_steps":5,"per_agent_artifact_bytes":1048576}}`)); e != nil {
		t.Fatal(e)
	}
	retry := execution.Retry{Version: 1, OperationID: "retry", IdempotencyKey: "retry", ExpectedRevision: 3, ExpectedGeneration: 1}
	r, e := reopened.RetryAgent(ctx, k, "a", retry)
	if e != nil || r.Generation != 2 {
		t.Fatal(r, e)
	}
	decide(t, reopened, activationFor(k, "a", 2))
	g, e = reopened.Agent(ctx, k, "a")
	if e != nil || g.Cursor != 3 || g.RemainingSteps != 2 {
		t.Fatal(g, e)
	}
	var used int
	if e = reopened.pool.QueryRow(ctx, `SELECT artifact_bytes FROM agent_states`).Scan(&used); e != nil || used != 4 {
		t.Fatal(used, e)
	}
}
func TestPolicyLegacyRecordedActionRetainsCreationDeadline(t *testing.T) {
	s, k := policyFixture(t)
	ctx := context.Background()
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", Content: []byte("legacy"), MediaType: "text/plain"}}})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	decide(t, s, a)
	// Explicit migration fixture: pre-policy journals have no admission-grant row.
	if _, e := s.pool.Exec(ctx, `DELETE FROM agent_step_grants; UPDATE experiments SET execution_created_at=clock_timestamp()-interval '2 seconds'`); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Accept(ctx, k, policyCommand("lower", 1, `{"schema_version":1,"type":"policy.patch","limits":{"duration_seconds":1}}`)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	acts, e := s.Actions(ctx, k, "a", 0, 10)
	if e != nil || len(acts) != 1 || acts[0].Status != "delivered" {
		t.Fatal("legacy grant silently shrunk", acts, e)
	}
}
func TestPolicyFreshAdmissionsUseLoweredLimits(t *testing.T) {
	for _, dimension := range []string{"max_agents", "max_program_bytes", "max_event_bytes", "per_agent_pending_events", "max_state_bytes", "max_actions_per_step", "max_action_bytes"} {
		t.Run(dimension, func(t *testing.T) {
			s, k := policyFixture(t)
			ctx := context.Background()
			p := program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", Content: []byte("x"), MediaType: "text/plain"}, {Kind: "artifact", Content: []byte("y"), MediaType: "text/plain"}}}
			registerScript(t, s, k, "a", p)
			if _, e := s.Accept(ctx, k, policyCommand("lower", 1, `{"schema_version":1,"type":"policy.patch","limits":{"`+dimension+`":1}}`)); e != nil {
				t.Fatal(e)
			}
			if dimension == "max_agents" || dimension == "max_program_bytes" {
				_, e := s.RegisterAgent(ctx, k, execution.Registration{Version: 1, OperationID: "b", IdempotencyKey: "b", ExpectedRevision: 2, AgentID: "b", Program: p, InitialState: json.RawMessage(`{}`)})
				if !errors.Is(e, core.ErrExhausted) {
					t.Fatal(e)
				}
				return
			}
			sub := execution.Submission{Version: 1, EventID: "one", Kind: "input", ExpectedRevision: 2, Data: json.RawMessage(`{}`)}
			_, e := s.AppendEvent(ctx, k, "a", sub)
			if dimension == "max_event_bytes" {
				if !errors.Is(e, core.ErrExhausted) {
					t.Fatal(e)
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			if dimension == "per_agent_pending_events" {
				sub.EventID = "two"
				if _, e = s.AppendEvent(ctx, k, "a", sub); !errors.Is(e, core.ErrExhausted) {
					t.Fatal(e)
				}
				return
			}
			n, e := s.NextInput(ctx, activationFor(k, "a", 1))
			if e != nil {
				t.Fatal(e)
			}
			out, e := (program.Scripted{}).Step(ctx, n.Input)
			if e != nil {
				t.Fatal(e)
			}
			for i := range out.Actions {
				out.Actions[i].ID = program.ActionID(n.Input.DecisionID, i)
			}
			if _, e = s.RecordDecision(ctx, n.Input, out); !errors.Is(e, core.ErrExhausted) {
				t.Fatal(e)
			}
		})
	}
}
