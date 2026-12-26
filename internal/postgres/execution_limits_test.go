package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"sync"
	"testing"
	"time"
)

func TestExecutionAdmissionRollbackAndConcurrentDuplicates(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	l := execution.DefaultLimits()
	l.Agents = 1
	l.PendingEvents = 1
	s.CreateExecution(ctx, k, core.Budget{}, l)
	p := program.Script{Version: "scripted/v1", CopyEvent: true}
	reg := execution.Registration{Version: 1, OperationID: "reg", IdempotencyKey: "reg", ExpectedRevision: 1, AgentID: "a", Program: p, ProgramDigest: p.Digest(), InitialState: json.RawMessage(`{}`)}
	if _, e := s.pool.Exec(ctx, `ALTER TABLE execution_registrations ADD CONSTRAINT abort_registration CHECK(false)`); e != nil {
		t.Fatal(e)
	}
	if _, e := s.RegisterAgent(ctx, k, reg); e == nil {
		t.Fatal("injected registration rollback absent")
	}
	var count int
	if e := s.pool.QueryRow(ctx, `SELECT registered_agents FROM experiments`).Scan(&count); e != nil || count != 0 {
		t.Fatal(count, e)
	}
	if _, e := s.Agent(ctx, k, "a"); !errors.Is(e, core.ErrNotFound) {
		t.Fatal(e)
	}
	s.pool.Exec(ctx, `ALTER TABLE execution_registrations DROP CONSTRAINT abort_registration`)
	if _, e := s.RegisterAgent(ctx, k, reg); e != nil {
		t.Fatal(e)
	}
	reg.AgentID = "b"
	reg.OperationID = "b"
	reg.IdempotencyKey = "b"
	if _, e := s.RegisterAgent(ctx, k, reg); !errors.Is(e, core.ErrExhausted) {
		t.Fatal(e)
	}
	event := execution.Submission{Version: 1, EventID: "event", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)}
	s.pool.Exec(ctx, `ALTER TABLE agent_wakeups ADD CONSTRAINT abort_wakeup CHECK(false)`)
	if _, e := s.AppendEvent(ctx, k, "a", event); e == nil {
		t.Fatal("injected wakeup rollback absent")
	}
	for _, table := range []string{"agent_inbox", "agent_activations", "agent_wakeups"} {
		if e := s.pool.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&count); e != nil || count != 0 {
			t.Fatal(table, count, e)
		}
	}
	s.pool.Exec(ctx, `ALTER TABLE agent_wakeups DROP CONSTRAINT abort_wakeup`)
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, e := s.AppendEvent(ctx, k, "a", event); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	g, e := s.Agent(ctx, k, "a")
	if e != nil || g.NextSequence != 1 {
		t.Fatal(g, e)
	}
	event.EventID = "overflow"
	if _, e := s.AppendEvent(ctx, k, "a", event); !errors.Is(e, core.ErrExhausted) {
		t.Fatal(e)
	}
}
func TestExecutionDeadlineStateAndArtifactLimits(t *testing.T) {
	for _, kind := range []string{"deadline", "state", "artifact", "route"} {
		t.Run(kind, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
			l := execution.DefaultLimits()
			l.StateBytes = 2
			l.ArtifactBytes = 1
			l.DurationSeconds = 1
			s.CreateExecution(ctx, k, core.Budget{}, l)
			script := program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", Content: []byte("ab"), MediaType: "text/plain"}}}
			registerScript(t, s, k, "a", script)
			data := json.RawMessage(`{}`)
			if kind == "state" {
				data = json.RawMessage(`{"too":"large"}`)
			}
			s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: data})
			a := activationFor(k, "a", 1)
			n, e := s.NextInput(ctx, a)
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
			if kind == "state" {
				if _, e = s.RecordDecision(ctx, n.Input, out); !errors.Is(e, core.ErrExhausted) {
					t.Fatal(e)
				}
				return
			}
			if _, e = s.RecordDecision(ctx, n.Input, out); e != nil {
				t.Fatal(e)
			}
			if kind == "deadline" {
				if _, e = s.pool.Exec(ctx, `UPDATE agent_step_grants SET deadline=clock_timestamp()-interval '1 second'`); e != nil {
					t.Fatal(e)
				}
			}
			if kind == "route" {
				a.RoutingGeneration = 2
				a.Seal()
				if _, e = s.DispatchAction(ctx, a); !errors.Is(e, core.ErrConflict) {
					t.Fatal(e)
				}
				return
			}
			if _, e = s.DispatchAction(ctx, a); e != nil {
				t.Fatal(e)
			}
			actions, e := s.Actions(ctx, k, "a", 0, 10)
			if e != nil || len(actions) != 1 {
				t.Fatal(actions, e)
			}
			want := "artifact_capacity_exhausted"
			if kind == "deadline" {
				want = "duration_exhausted"
			}
			if actions[0].Reason != want {
				t.Fatal(actions)
			}
		})
	}
	// One real elapsed-time boundary supplements the deterministic DB-clock setup.
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "short"}
	l := execution.DefaultLimits()
	l.DurationSeconds = 1
	s.CreateExecution(ctx, k, core.Budget{}, l)
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	time.Sleep(1050 * time.Millisecond)
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "late", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)}); !errors.Is(e, core.ErrExhausted) {
		t.Fatal(e)
	}
}
func TestArtifactPublicationRollback(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", Content: []byte{0, 255, 2}, MediaType: "application/octet-stream"}}})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
	a := activationFor(k, "a", 1)
	decide(t, s, a)
	s.pool.Exec(ctx, `ALTER TABLE execution_artifacts ADD CONSTRAINT abort_artifact CHECK(false)`)
	if _, e := s.DispatchAction(ctx, a); e == nil {
		t.Fatal("artifact transaction did not fail")
	}
	var used, count int
	s.pool.QueryRow(ctx, `SELECT artifact_bytes FROM agent_states`).Scan(&used)
	s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_artifacts`).Scan(&count)
	if used != 0 || count != 0 {
		t.Fatal(used, count)
	}
	actions, e := s.Actions(ctx, k, "a", 0, 10)
	if e != nil || actions[0].Status != "pending" {
		t.Fatal(actions, e)
	}
	s.pool.Exec(ctx, `ALTER TABLE execution_artifacts DROP CONSTRAINT abort_artifact`)
	if _, e = s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	artifact, e := s.Artifact(ctx, k, actions[0].ID)
	if e != nil || len(artifact.Content) != 3 || artifact.Content[1] != 255 {
		t.Fatal(artifact, e)
	}
}

func TestExecutionConfiguredByteAndFanoutBounds(t *testing.T) {
	for _, kind := range []string{"program", "event", "actions", "fanout"} {
		t.Run(kind, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
			l := execution.DefaultLimits()
			p := program.Script{Version: "scripted/v1", CopyEvent: true}
			switch kind {
			case "program":
				l.ProgramBytes = 1
			case "event":
				l.EventBytes = 2
			case "actions":
				l.ActionBytes = 2
			case "fanout":
				l.Fanout = 1
				p.Actions = []program.Instruction{{Kind: "artifact", Content: []byte("x"), MediaType: "text/plain"}, {Kind: "finish"}}
			}
			if _, e := s.CreateExecution(ctx, k, core.Budget{}, l); e != nil {
				t.Fatal(e)
			}
			r := execution.Registration{Version: 1, OperationID: "r", IdempotencyKey: "r", ExpectedRevision: 1, AgentID: "a", Program: p, ProgramDigest: p.Digest(), InitialState: json.RawMessage(`{}`)}
			_, e := s.RegisterAgent(ctx, k, r)
			if kind == "program" || kind == "fanout" {
				if !errors.Is(e, core.ErrExhausted) {
					t.Fatal(e)
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			sub := execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)}
			if _, e = s.AppendEvent(ctx, k, "a", sub); e != nil {
				t.Fatal("inclusive event boundary rejected", e)
			}
			if kind == "event" {
				sub.EventID = "large"
				sub.Data = json.RawMessage(`123`)
				if _, e = s.AppendEvent(ctx, k, "a", sub); !errors.Is(e, core.ErrExhausted) {
					t.Fatal(e)
				}
				return
			}
			n, e := s.NextInput(ctx, activationFor(k, "a", 1))
			if e != nil {
				t.Fatal(e)
			}
			if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: json.RawMessage(`{}`)}); !errors.Is(e, core.ErrExhausted) {
				t.Fatal(e)
			}
		})
	}
}
