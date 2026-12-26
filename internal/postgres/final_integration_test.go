package postgres

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
)

func completeFinalCommands(t *testing.T, s *Store, k core.Scope) {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < 8; i++ {
		c, e := s.Claim(ctx, k, "final", time.Now(), time.Minute)
		if errors.Is(e, core.ErrNotFound) {
			return
		}
		if e != nil {
			t.Fatal(e)
		}
		for _, state := range []core.CommandState{core.Applied, core.Completed} {
			if e = s.Advance(ctx, k, c.Command.OperationID, state); e != nil {
				t.Fatal(e)
			}
		}
		if e = s.Ack(ctx, k, c, time.Now()); e != nil {
			t.Fatal(e)
		}
	}
	t.Fatal("command drain exceeded bound")
}

func TestFinalPausedFenceDrainsExactActivation(t *testing.T) {
	for _, kind := range []core.CommandKind{core.CommandCancel, core.CommandRevoke} {
		for _, successor := range []bool{false, true} {
			t.Run(string(kind)+map[bool]string{false: "/pending", true: "/successor"}[successor], func(t *testing.T) {
				s, dsn := database(t)
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				k := core.Scope{OrganizationID: "org", ExperimentID: "paused"}
				if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
					t.Fatal(e)
				}
				registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "finish"}}})
				if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: []byte(`{"never":"evaluate"}`)}); e != nil {
					t.Fatal(e)
				}
				a := activationFor(k, "a", 1)
				if successor {
					c, e := s.ClaimActivation(ctx, "local", 1, "before-pause", time.Minute)
					if e != nil {
						t.Fatal(e)
					}
					if e = s.AckActivation(ctx, c); e != nil {
						t.Fatal(e)
					}
				}
				if _, e := s.Accept(ctx, k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
					t.Fatal(e)
				}
				if successor {
					n, e := s.NextInput(ctx, a)
					if e != nil || !n.Closed {
						t.Fatal(n, e)
					}
					a = activationFor(k, "a", 2)
				}
				// Authorized paused work is genuinely held, before the fence changes authority.
				if _, e := s.ClaimActivation(ctx, "local", 1, "paused", time.Minute); !errors.Is(e, core.ErrNotFound) {
					t.Fatalf("unfenced pause leaked claim: %v", e)
				}
				if _, e := s.Accept(ctx, k, core.Command{OperationID: "fence", IdempotencyKey: "fence", Kind: kind, ExpectedRevision: 2}); e != nil {
					t.Fatal(e)
				}
				c, e := s.ClaimActivation(ctx, "local", 1, "fenced-drain", time.Minute)
				if e != nil {
					t.Fatalf("fenced paused activation cannot drain: %v", e)
				}
				if c.Activation != a {
					t.Fatalf("identity replaced: %#v != %#v", c.Activation, a)
				}
				acts := execution.Activities{Store: s}
				if _, e = acts.ExecutionDispatchScheduled(ctx, a); e != nil {
					t.Fatal(e)
				}
				n, e := acts.ExecutionNext(ctx, a)
				if e != nil || !n.Closed || n.Input.DecisionID != "" {
					t.Fatal("fence admitted input", n, e)
				}
				if e = s.AckActivation(ctx, c); e != nil {
					t.Fatal(e)
				}
				witness, e := pgx.Connect(ctx, dsn)
				if e != nil {
					t.Fatal(e)
				}
				defer witness.Close(context.Background())
				var wakeups, decisions, effects, grants int
				var state, reason string
				if e = witness.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_wakeups),(SELECT count(*) FROM agent_decisions),(SELECT count(*) FROM effects),(SELECT count(*) FROM agent_step_grants),state,reason FROM agent_activations WHERE generation=$1`, a.Generation).Scan(&wakeups, &decisions, &effects, &grants, &state, &reason); e != nil {
					t.Fatal(e)
				}
				if wakeups != 0 || decisions != 0 || effects != 0 || grants != 0 || state != "blocked" || reason != "cancelled" {
					t.Fatal(wakeups, decisions, effects, grants, state, reason)
				}
				completeFinalCommands(t, s, k)
				if _, e = s.Accept(ctx, k, retentionCommand("close_for_retention", 3)); e != nil {
					t.Fatal("zero-exposure fenced pause cannot close", e)
				}
				drainRetention(t, s, k, "closed")
			})
		}
	}
}

func TestFinalJournalExactReopenAndClosedReplay(t *testing.T) {
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "org", ExperimentID: "journal"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	initial := []byte(` { "initial" : "<>&" } `)
	event := []byte(` { "event" : "<>&" } `)
	next := []byte(` { "next" : "<>&" } `)
	message := []byte(` { "message" : "<>&" } `)
	_, e := s.RegisterAgent(ctx, k, execution.Registration{Version: 1, OperationID: "reg", IdempotencyKey: "reg", ExpectedRevision: 1, AgentID: "a", InitialState: initial, Program: program.Script{Version: "scripted/v1", CopyEvent: true}})
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: event}); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	out := program.Output{State: next, Actions: []program.Action{{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "message", Recipient: "b", Message: message}}}
	if _, e = s.RecordDecision(ctx, n.Input, out); e != nil {
		t.Fatal(e)
	} // committed reply deliberately discarded
	reopened, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, reopened)
	defer reopened.Close()
	replay, ok, e := reopened.ReadDecision(ctx, n.Input)
	if e != nil || !ok {
		t.Fatal(ok, e)
	}
	if !bytes.Equal(replay.State, next) || !bytes.Equal(replay.Actions[0].Message, message) {
		t.Errorf("journal changed exact output: state=%s message=%s", replay.State, replay.Actions[0].Message)
	}
	changed := n.Input
	changed.Event.Data = []byte(`{"event":"<>&"}`)
	if _, _, e = reopened.ReadDecision(ctx, changed); !errors.Is(e, core.ErrConflict) {
		t.Errorf("changed-byte retry accepted: %v", e)
	}
	changed = n.Input
	changed.State = []byte(`{"initial":"<>&"}`)
	if _, e = reopened.RecordDecision(ctx, changed, out); !errors.Is(e, core.ErrConflict) {
		t.Errorf("changed initial bytes accepted: %v", e)
	}
	if _, e = reopened.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`)}); e != nil {
		t.Fatal("lost committed reply failed replay", e)
	}
	witness, e := pgx.Connect(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer witness.Close(context.Background())
	var ib, ob, state []byte
	var version, cursor, count int
	if e = witness.QueryRow(ctx, `SELECT input,output,(SELECT state FROM agent_states),(SELECT state_version FROM agent_states),(SELECT consumed_cursor FROM agent_states),(SELECT count(*) FROM agent_decisions) FROM agent_decisions`).Scan(&ib, &ob, &state, &version, &cursor, &count); e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(state, next) || version != 1 || cursor != 1 || count != 1 {
		t.Fatal("duplicate state advancement", string(state), version, cursor, count)
	}
	for _, v := range []struct {
		raw, want []byte
		label     string
	}{{ib, initial, "initial"}, {ib, event, "event"}, {ob, next, "next"}, {ob, message, "message"}} {
		if !bytes.Contains(v.raw, []byte(base64.StdEncoding.EncodeToString(v.want))) {
			t.Errorf("SQL lacks original %s byte supplement", v.label)
		}
	}
	for _, closed := range []bool{false, true} {
		if closed {
			fenceRetention(t, s, k)
			if _, e = s.DispatchAction(ctx, a); e != nil {
				t.Fatal(e)
			}
			finishRetentionAgent(t, s, a)
			if _, e = s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
				t.Fatal(e)
			}
			drainRetention(t, s, k, "closed")
		}
		d, e := reopened.Decision(ctx, k, "a", n.Input.DecisionID)
		if e != nil {
			t.Fatal(e)
		}
		if !bytes.Equal(d.Input.State, initial) || !bytes.Equal(d.Input.Event.Data, event) || !bytes.Equal(d.Output.State, next) || !bytes.Equal(d.Output.Actions[0].Message, message) {
			t.Errorf("detail changed bytes closed=%v", closed)
		}
		ds, e := reopened.Decisions(ctx, k, "a", 0, 10)
		if e != nil || len(ds) != 1 {
			t.Fatal(ds, e)
		}
		if !bytes.Equal(ds[0].Output.State, next) {
			t.Errorf("list changed bytes closed=%v", closed)
		}
		r, found, e := reopened.ReadDecision(ctx, n.Input)
		if e != nil || !found || !bytes.Equal(r.State, next) {
			t.Errorf("replay changed bytes closed=%v: %s %v %v", closed, r.State, found, e)
		}
	}
}

func TestFinalLegacyJournalInspectionNeverAuthorizesReplay(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "legacy", ExperimentID: "journal"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	in := program.Input{Version: 1, ProgramDigest: strings.Repeat("a", 64), ProgramVersion: "scripted/v1", ActivationGeneration: 1, Scope: k, AgentID: "a", ActivationID: "act", DecisionID: "decision", Event: program.Event{ID: "e", Data: []byte(`{ "s" : "<>&" }`)}, State: []byte(`{}`), PolicyRevision: 1, CellID: "local", RoutingGeneration: 1}
	if e := s.RegisterProgram(ctx, in); e != nil {
		t.Fatal(e)
	}
	out := program.Output{State: in.Event.Data}
	ib, _ := json.Marshal(in)
	ob, _ := json.Marshal(out)
	// This is the historical encoder, not a new journal written and relabelled.
	if _, e := s.pool.Exec(ctx, `INSERT INTO agent_decisions(org,run,agent,decision,input,output,cursor,policy_revision) VALUES($1,$2,'a','decision',$3,$4,0,1)`, k.OrganizationID, k.ExperimentID, ib, ob); e != nil {
		t.Fatal(e)
	}
	for _, closed := range []bool{false, true} {
		if closed {
			fenceRetention(t, s, k)
			if _, e := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
				t.Fatal(e)
			}
			for i := 0; i < 100; i++ {
				if e := s.DrainRetention(ctx); e != nil {
					t.Fatal(e)
				}
			}
		}

		d, e := s.Decision(ctx, k, "a", "decision")
		if e != nil || string(d.Output.State) != `{"s":"\u003c\u003e\u0026"}` {
			t.Fatal("legacy inspection lost", d, e)
		}
		if _, found, e := s.ReadDecision(ctx, in); !errors.Is(e, core.ErrContentUnavailable) {
			t.Errorf("legacy replay advertised exact bytes closed=%v found=%v err=%v", closed, found, e)
		}
		if _, e := (&execution.Activities{Store: s}).ExecutionDecideScheduled(ctx, execution.ProgressStepInput{Activation: execution.Activation{Scope: k, AgentID: "a"}, Step: execution.StepInput{Input: in}}); e == nil {
			t.Error("legacy execution treated as exact replay")
		}
	}
	var gotIn, gotOut []byte
	var raw, digest string
	if e := s.pool.QueryRow(ctx, `SELECT input,output,row_to_json(d)::text,m.digest FROM agent_decisions d JOIN retention_manifest m ON m.org=d.org AND m.run=d.run AND m.table_index=2 AND m.row_key=ARRAY[d.agent,d.decision]`).Scan(&gotIn, &gotOut, &raw, &digest); e != nil {
		t.Fatal(e)
	}
	if !bytes.Equal(gotIn, ib) || !bytes.Equal(gotOut, ob) || program.Digest([]byte(raw)) != digest {
		t.Fatal("legacy evidence rewritten")
	}
}

func TestFinalFencedDrainPreservesUnknownLiability(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "held-liability"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 5}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: "unknown", ExpectedRevision: 1, Maximum: core.Budget{Micros: 5}}); e != nil {
		t.Fatal(e)
	}
	if e := s.Dispatch(ctx, k, "unknown", 1); e != nil {
		t.Fatal(e)
	}
	if e := s.MarkUnknown(ctx, k, "unknown"); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Accept(ctx, k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandCancel, ExpectedRevision: 2}); e != nil {
		t.Fatal(e)
	}
	c, e := s.ClaimActivation(ctx, "local", 1, "drain", time.Minute)
	if e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, c.Activation)
	if e != nil || !n.Closed {
		t.Fatal(n, e)
	}
	if e = s.AckActivation(ctx, c); e != nil {
		t.Fatal(e)
	}
	completeFinalCommands(t, s, k)
	var state string
	var reserved, decisions int
	if e = s.pool.QueryRow(ctx, `SELECT state,(SELECT reserved_micros FROM experiments),(SELECT count(*) FROM agent_decisions) FROM effects`).Scan(&state, &reserved, &decisions); e != nil || state != "unknown" || reserved != 5 || decisions != 0 {
		t.Fatal(state, reserved, decisions, e)
	}
	if _, e = s.Accept(ctx, k, retentionCommand("close_for_retention", 3)); !errors.Is(e, core.ErrDenied) {
		t.Fatal("unknown hold released by terminalization", e)
	}
}

func TestFinalJournalEncodedBoundsAreAtomic(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "bounds"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	in := program.Input{Version: 1, ProgramDigest: strings.Repeat("a", 64), ProgramVersion: "scripted/v1", ActivationGeneration: 1, Scope: k, AgentID: "a", ActivationID: "act", DecisionID: "decision", Event: program.Event{ID: "e", Data: []byte(`{}`)}, State: []byte(`{}`), PolicyRevision: 1, CellID: "local", RoutingGeneration: 1}
	if e := s.RegisterProgram(ctx, in); e != nil {
		t.Fatal(e)
	}
	// Semantically tiny but exact bytes exceed the unchanged SQL output bound.
	large := []byte("{" + strings.Repeat(" ", 65534) + "}")
	out := program.Output{State: large, Actions: []program.Action{{ID: program.ActionID(in.DecisionID, 0), Kind: "message", Recipient: "b", Message: large}}}
	if e := out.Validate(); e != nil {
		t.Fatal("test precondition", e)
	}
	if _, e := s.RecordDecision(ctx, in, out); !errors.Is(e, core.ErrExhausted) {
		t.Fatal("encoded bound not classified before SQL", e)
	}
	var rows, version int
	if e := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_decisions),state_version FROM agent_states`).Scan(&rows, &version); e != nil || rows != 0 || version != 0 {
		t.Fatal("oversize advanced state", rows, version, e)
	}
	out.State = []byte(`{}`)
	out.Actions[0].Message = []byte(`{}`)
	if _, e := s.RecordDecision(ctx, in, out); e != nil {
		t.Fatal("bounded positive control", e)
	}
	for _, raw := range [][]byte{[]byte(`{"JournalVersion":2,"Value":{}}`), []byte(`{"JournalVersion":1,"Value":{"Output":{"State":{},"Actions":[]}}}`), bytes.Repeat([]byte(" "), 131073)} {
		if _, _, e := decodeDecisionOutput(raw); e == nil {
			t.Fatal("unsupported/incomplete/unbounded encoding accepted")
		}
	}
}

func TestFinalJournalProgramByteSupplements(t *testing.T) {
	state := []byte(` { "program" : "<>&" } `)
	message := []byte(` { "message" : "<>&" } `)
	in := program.Input{Version: 1, ProgramDigest: strings.Repeat("a", 64), ProgramVersion: "scripted/v1", ActivationGeneration: 1, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", ActivationID: "act", DecisionID: "decision", Event: program.Event{ID: "e", Data: []byte(`{}`)}, State: []byte(`{}`), PolicyRevision: 1, CellID: "local", RoutingGeneration: 1, Program: &program.Script{Version: "scripted/v1", State: state, Actions: []program.Instruction{{Kind: "message", Recipient: "b", Message: message}}}}
	b := decisionInputBytes(in)
	got, exact, e := decodeDecisionInput(b)
	if e != nil || !exact || !bytes.Equal(got.Program.State, state) || !bytes.Equal(got.Program.Actions[0].Message, message) {
		t.Fatal("program bytes normalized", got, e)
	}
	if !bytes.Equal(in.Program.State, state) || !bytes.Equal(in.Program.Actions[0].Message, message) {
		t.Fatal("encoder mutated source program")
	}
}
