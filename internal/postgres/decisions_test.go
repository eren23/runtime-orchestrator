package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"strings"
	"testing"
	"time"
)

func TestDecisionAtomicRestartAndRoute(t *testing.T) {
	s, url := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{})
	in := program.Input{Version: 1, ProgramDigest: strings.Repeat("a", 64), ProgramVersion: "scripted/v1", ActivationGeneration: 1, Scope: k, AgentID: "a", ActivationID: "activation", DecisionID: "decision", Event: program.Event{ID: "event", Data: json.RawMessage(`{}`)}, State: json.RawMessage(`{}`), PolicyRevision: 1, CellID: "local", RoutingGeneration: 1}
	if e := s.RegisterProgram(ctx, in); e != nil {
		t.Fatal(e)
	}
	out := program.Output{State: json.RawMessage(`{"next":1}`), Actions: []program.Action{{ID: program.ActionID(in.DecisionID, 0), Kind: "message", Recipient: "b", Message: json.RawMessage(`{}`)}}}
	if _, e := s.RecordDecision(ctx, in, out); e != nil {
		t.Fatal(e)
	}
	s2, e := Open(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, s2)
	defer s2.Close()
	got, ok, e := s2.ReadDecision(ctx, in)
	if e != nil || !ok || string(got.State) != string(out.State) {
		t.Fatal(got, ok, e)
	}
	var actions, version, cursor int
	if e = s2.pool.QueryRow(ctx, "SELECT count(*) FROM proposed_actions WHERE state='pending'").Scan(&actions); e != nil || actions != 1 {
		t.Fatal(actions, e)
	}
	if e = s2.pool.QueryRow(ctx, "SELECT state_version,consumed_cursor FROM agent_states").Scan(&version, &cursor); e != nil || version != 1 || cursor != 1 {
		t.Fatal(version, cursor, e)
	}
	if _, e = s2.RecordDecision(ctx, in, out); e != nil {
		t.Fatal(e)
	}
	changed := in
	changed.Event.Data = json.RawMessage(`{"changed":true}`)
	if _, _, e = s2.ReadDecision(ctx, changed); !errors.Is(e, core.ErrConflict) {
		t.Fatal(e)
	}
	changed = in
	changed.DecisionID = "next"
	changed.State = in.State
	changed.Cursor = 1
	changed.StateVersion = 1
	if _, e = s2.RecordDecision(ctx, changed, program.Output{State: json.RawMessage(`{}`)}); !errors.Is(e, core.ErrConflict) {
		t.Fatal(e)
	}
	// A forced action insertion failure witnesses atomic rollback of state+decision.
	if _, e = s2.pool.Exec(ctx, `CREATE FUNCTION reject_action() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected'; END $$; CREATE TRIGGER reject_action BEFORE INSERT ON proposed_actions FOR EACH ROW EXECUTE FUNCTION reject_action()`); e != nil {
		t.Fatal(e)
	}
	next := in
	next.DecisionID = "next"
	next.State = out.State
	next.Cursor = 1
	next.StateVersion = 1
	out.Actions[0].ID = program.ActionID(next.DecisionID, 0)
	if _, e = s2.RecordDecision(ctx, next, out); e == nil {
		t.Fatal("injection did not fail")
	}
	if _, ok, e = s2.ReadDecision(ctx, next); e != nil || ok {
		t.Fatal("partial decision", ok, e)
	}
	if e = s2.pool.QueryRow(ctx, "SELECT state_version FROM agent_states").Scan(&version); e != nil || version != 1 {
		t.Fatal("partial state", version, e)
	}
}
func TestCellsClaimOnlyPersistedOwnership(t *testing.T) {
	s, url := database(t)
	ctx := context.Background()
	b, e := OpenForCell(ctx, url, "b", 2)
	if e != nil {
		t.Fatal(e)
	}
	defer b.Close()
	bindFixtureRecovery(t, b)
	for _, item := range []struct {
		s   *Store
		run string
	}{{s, "a"}, {b, "b"}} {
		k := core.Scope{OrganizationID: "org", ExperimentID: item.run}
		if _, e = item.s.Create(ctx, k, core.Budget{}); e != nil {
			t.Fatal(e)
		}
		if _, e = item.s.Accept(ctx, k, core.Command{OperationID: "op", IdempotencyKey: "key", Kind: core.CommandUpdate, ExpectedRevision: 1, Payload: []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)}); e != nil {
			t.Fatal(e)
		}
	}
	for _, r := range []Routed{{Store: s, CellID: "local", RoutingGeneration: 1}, {Store: b, CellID: "b", RoutingGeneration: 2}} {
		k, _, e := r.ClaimNext(ctx, "worker", time.Now(), time.Minute)
		if e != nil {
			t.Fatal(e)
		}
		want := "a"
		if r.CellID == "b" {
			want = "b"
		}
		if k.ExperimentID != want {
			t.Fatal(k, r.CellID)
		}
		if e = r.ValidateRoute(ctx, k, "wrong", r.RoutingGeneration); !errors.Is(e, core.ErrConflict) {
			t.Fatal(e)
		}
	}
}

func TestDecisionRejectsFenceAndStaleActivation(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{})
	in := program.Input{Version: 1, ProgramDigest: strings.Repeat("a", 64), ProgramVersion: "scripted/v1", ActivationGeneration: 1, Scope: k, AgentID: "a", ActivationID: "act", DecisionID: "decision", Event: program.Event{ID: "e", Data: json.RawMessage(`{}`)}, State: json.RawMessage(`{}`), CellID: "local", RoutingGeneration: 1, PolicyRevision: 1}
	if e := s.RegisterProgram(ctx, in); e != nil {
		t.Fatal(e)
	}
	out := program.Output{State: json.RawMessage(`{}`)}
	bad := in
	bad.ActivationGeneration = 2
	if _, e := s.RecordDecision(ctx, bad, out); !errors.Is(e, core.ErrConflict) {
		t.Fatal("stale activation allowed", e)
	}
	bad = in
	bad.CellID = "foreign"
	if _, e := s.RecordDecision(ctx, bad, out); !errors.Is(e, core.ErrConflict) {
		t.Fatal("foreign route allowed", e)
	}
	s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandCancel, ExpectedRevision: 1})
	if _, e := s.RecordDecision(ctx, in, out); !errors.Is(e, core.ErrDenied) {
		t.Fatal("fenced decision allowed", e)
	}
	if _, ok, e := s.ReadDecision(ctx, in); e != nil || ok {
		t.Fatal("rejected decision persisted", ok, e)
	}
}
