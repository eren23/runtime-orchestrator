package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"testing"
	"time"
)

func retentionCommand(kind string, revision uint64) core.Command {
	return core.Command{OperationID: kind, IdempotencyKey: kind, Kind: core.CommandKind(kind), ExpectedRevision: revision, Payload: []byte(`{"version":1}`)}
}
func fenceRetention(t *testing.T, s *Store, k core.Scope) {
	t.Helper()
	ctx := context.Background()
	if _, e := s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandCancel, ExpectedRevision: 1, Payload: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	c, e := s.Claim(ctx, k, "retention-test", time.Now(), time.Minute)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Advance(ctx, k, "cancel", core.Applied); e != nil {
		t.Fatal(e)
	}
	if e = s.Advance(ctx, k, "cancel", core.Completed); e != nil {
		t.Fatal(e)
	}
	if e = s.Ack(ctx, k, c, time.Now()); e != nil {
		t.Fatal(e)
	}
}
func drainRetention(t *testing.T, s *Store, k core.Scope, phase string) core.RetentionStatus {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := 0; i < 160; i++ {
		if e := s.DrainRetention(ctx); e != nil {
			t.Fatal(e)
		}
		st, e := s.Retention(ctx, k)
		if e != nil {
			t.Fatal(e)
		}
		if st.Phase == phase && (phase != "closed" || st.ReplayAvailable) {
			return st
		}
	}
	t.Fatal("bounded retention did not reach", phase)
	return core.RetentionStatus{}
}
func TestRetentionClosureExpiryPermanentAuthority(t *testing.T) {
	s, url := database(t)
	ctx := context.Background()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	s.retentionClock = func() time.Time { return now }
	k := core.Scope{OrganizationID: "retention", ExperimentID: "one"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Accept(ctx, k, retentionCommand("close_for_retention", 1)); !errors.Is(e, core.ErrDenied) {
		t.Fatal("unfenced closure", e)
	}
	fenceRetention(t, s, k)
	close := retentionCommand("close_for_retention", 2)
	if _, e := s.Accept(ctx, k, close); e != nil {
		t.Fatal(e)
	}
	st := drainRetention(t, s, k, "closed")
	if st.ClosedAt == nil || !st.ClosedAt.Equal(now) || !st.ReplayAvailable {
		t.Fatal(st)
	}
	other, e := Open(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, other)
	defer other.Close()
	other.retentionClock = func() time.Time { return now }
	if _, e = other.Accept(ctx, k, close); e != nil {
		t.Fatal("exact close reconnect", e)
	}
	again, e := other.Retention(ctx, k)
	if e != nil || !again.ClosedAt.Equal(*st.ClosedAt) {
		t.Fatal(again, e)
	}
	if _, e = other.Create(ctx, k, core.Budget{}); e == nil {
		t.Fatal("closed ID reused")
	}
}

func finishRetentionAgent(t *testing.T, s *Store, a execution.Activation) {
	t.Helper()
	ctx := context.Background()
	c, e := s.ClaimActivation(ctx, "local", 1, "test", time.Minute)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.AckActivation(ctx, c); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, a)
	if e != nil || !n.Closed {
		t.Fatal(n, e)
	}
}
func TestRetentionUnknownLiabilitySurvivesWorkingExpiry(t *testing.T) {
	s, url := database(t)
	ctx := context.Background()
	now := time.Now().UTC()
	s.retentionClock = func() time.Time { return now }
	k := core.Scope{OrganizationID: "unknown", ExperimentID: "run"}
	other := core.Scope{OrganizationID: "unknown", ExperimentID: "eligible"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 100}); e != nil {
		t.Fatal(e)
	}
	q := core.EffectRequest{OperationID: "unresolved", ExpectedRevision: 1, Maximum: core.Budget{Micros: 80}, Payload: []byte("retained-required")}
	if _, e := s.Reserve(ctx, k, q); e != nil {
		t.Fatal(e)
	}
	if e := s.Dispatch(ctx, k, q.OperationID, 1); e != nil {
		t.Fatal(e)
	}
	if e := s.MarkUnknown(ctx, k, q.OperationID); e != nil {
		t.Fatal(e)
	}
	fenceRetention(t, s, k)
	if _, e := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); !errors.Is(e, core.ErrDenied) {
		t.Fatal(e)
	}
	if _, e := s.Create(ctx, other, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	fenceRetention(t, s, other)
	if _, e := s.Accept(ctx, other, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, other, "closed")
	now = now.Add(100 * 24 * time.Hour)
	if e := s.DrainRetention(ctx); e != nil {
		t.Fatal(e)
	}
	w, e := pgx.Connect(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close(ctx)
	var payload []byte
	var held int
	var phase, state string
	if e = w.QueryRow(ctx, `SELECT f.payload,f.state,e.reserved_micros,e.retention_phase FROM effects f JOIN experiments e ON e.org=f.org AND e.id=f.run WHERE f.org=$1 AND f.run=$2`, k.OrganizationID, k.ExperimentID).Scan(&payload, &state, &held, &phase); e != nil || string(payload) != "retained-required" || held != 80 || state != "unknown" || phase != "open" {
		t.Fatal(string(payload), state, held, phase, e)
	}
}

func TestRetentionRuntimeCleanupBlocksUntilReconciled(t *testing.T) {
	s, p, a, in := runtimeInput(t)
	ctx := context.Background()
	now := time.Now().UTC()
	s.retentionClock = func() time.Time { return now }
	if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	fenceRetention(t, s, a.Scope)
	c, e := s.ClaimActivation(ctx, "local", 1, "test", time.Minute)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.AckActivation(ctx, c); e != nil {
		t.Fatal(e)
	}
	if _, e = s.NextInput(ctx, a); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Accept(ctx, a.Scope, retentionCommand("close_for_retention", 2)); !errors.Is(e, core.ErrDenied) {
		t.Fatal("live runtime closed", e)
	}
	now = now.Add(100 * 24 * time.Hour)
	if e = s.DrainRetention(ctx); e != nil {
		t.Fatal(e)
	}
	x, e := s.Get(ctx, a.Scope)
	if e != nil || x.Reserved.Micros == 0 {
		t.Fatal(x, e)
	}
	p.live = false
	if e = s.ReconcileRuntimeCleanup(ctx, a.Scope, a.AgentID, in.DecisionID); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Accept(ctx, a.Scope, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, a.Scope, "closed")
	before := p.launch.calls
	if _, e = (&execution.Activities{Store: s}).ExecutionDecideScheduled(ctx, execution.ProgressStepInput{Activation: a, Step: execution.StepInput{Input: in}}); e == nil {
		t.Fatal("closed activation reran")
	}
	if p.creates != 1 || p.launch.calls != before {
		t.Fatal(p.creates, p.launch.calls, before)
	}
}

func TestRetentionStrictPayloadAllowsJSONWhitespace(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "json", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	fenceRetention(t, s, k)
	c := retentionCommand("close_for_retention", 2)
	// Refuse a different object, duplicate field, non-integer or trailing value before the valid close.
	for _, invalid := range []string{`{"version":2}`, `{"Version":1}`, `{"version":1,"version":1}`,
		`{"version":1.0}`, `{"version":1,"extra":null}`, `{"version":1}{}`, `{"version":1`} {
		c.Payload = []byte(invalid)
		if _, err := s.Accept(ctx, k, c); !errors.Is(err, core.ErrInvalid) {
			t.Fatalf("Expected an invalid payload error for %s. Got %v.", invalid, err)
		}
	}
	c.Payload = []byte(` { "version" : 1 } `)
	if _, e := s.Accept(ctx, k, c); e != nil {
		t.Fatal("strict DTO rejects valid whitespace", e)
	}
}

func TestRetentionOldMutationNamespacesFailClosed(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "aliases", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	a := artifactSetup(t, s, k, "a")
	if _, e := s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	finishRetentionAgent(t, s, a)
	decisions, e := s.Decisions(ctx, k, "a", 0, 10)
	if e != nil || len(decisions) != 1 {
		t.Fatal(decisions, e)
	}
	in, out := decisions[0].Input, decisions[0].Output
	fenceRetention(t, s, k)
	if _, e = s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, k, "closed")
	script := program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", FromEvent: true, MediaType: "application/json"}}}
	checks := map[string]func() error{
		"create":           func() error { _, e := s.Create(ctx, k, core.Budget{}); return e },
		"create_execution": func() error { _, e := s.CreateExecution(ctx, k, core.Budget{}, execution.DefaultLimits()); return e },
		"command_alias": func() error {
			_, e := s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandCancel, ExpectedRevision: 1, Payload: []byte(`{}`)})
			return e
		},
		"registration_alias": func() error {
			_, e := s.RegisterAgent(ctx, k, execution.Registration{Version: 1, OperationID: "a", IdempotencyKey: "a", ExpectedRevision: 1, AgentID: "a", Program: script, ProgramDigest: script.Digest(), InitialState: []byte(`{}`)})
			return e
		},
		"event": func() error {
			_, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: []byte(`{"answer":42}`)})
			return e
		},
		"retry_alias": func() error {
			_, e := s.RetryAgent(ctx, k, "a", execution.Retry{Version: 1, OperationID: "retry", IdempotencyKey: "retry", ExpectedRevision: 2, ExpectedGeneration: 1})
			return e
		},
		"record_decision":  func() error { _, e := s.RecordDecision(ctx, in, out); return e },
		"register_program": func() error { return s.RegisterProgram(ctx, in) },
		"next_input":       func() error { _, e := s.NextInput(ctx, a); return e },
		"dispatch_action":  func() error { _, e := s.DispatchAction(ctx, a); return e },
		"effect": func() error {
			_, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: "old", ExpectedRevision: 1, Maximum: core.Budget{}})
			return e
		},
		"command_delivery": func() error { _, e := s.Claim(ctx, k, "stale", time.Now(), time.Second); return e },
		"route":            func() error { return s.ValidateRoute(ctx, k, "local", 1) },
	}
	for name, call := range checks {
		if e = call(); e == nil {
			t.Fatal("old mutation admitted", name)
		}
	}

	var used, reserved int
	if e = s.pool.QueryRow(ctx, `SELECT used_micros,reserved_micros FROM experiments WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID).Scan(&used, &reserved); e != nil || used != 0 || reserved != 0 {
		t.Fatal(used, reserved, e)
	}
}

func TestRetentionReadsDoNotNestPoolLeases(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "one-connection", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	a := artifactSetup(t, s, k, "a")
	if _, e := s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	finishRetentionAgent(t, s, a)
	decisions, e := s.Decisions(ctx, k, "a", 0, 10)
	if e != nil || len(decisions) != 1 {
		t.Fatal(decisions, e)
	}
	fenceRetention(t, s, k)
	if _, e = s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, k, "closed")
	cfg := s.pool.Config()
	cfg.MaxConns = 1
	s.pool.Close()
	s.pool, e = pgxpool.NewWithConfig(ctx, cfg)
	if e != nil {
		t.Fatal(e)
	}
	for _, mode := range []string{"recovery", "decisions", "actions"} {
		t.Run(mode, func(t *testing.T) {
			call, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			var e error
			switch mode {
			case "recovery":
				_, _, e = s.ReadDecision(call, decisions[0].Input)
			case "decisions":
				_, e = s.Decisions(call, k, "a", 0, 10)
			case "actions":
				_, e = s.Actions(call, k, "a", 0, 10)
			}
			if e != nil {
				t.Fatal("retained read exhausted its own pool", e)
			}
		})
	}
}
