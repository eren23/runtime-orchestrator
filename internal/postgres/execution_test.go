package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"testing"
	"time"
)

func TestInboxGenerationIdleRetry(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.CreateExecution(ctx, k, core.Budget{}, execution.DefaultLimits()); e != nil {
		t.Fatal(e)
	}
	req := execution.Registration{Version: 1, OperationID: "reg", IdempotencyKey: "reg", ExpectedRevision: 1, AgentID: "a", Program: program.Script{Version: "scripted/v1", CopyEvent: true}, InitialState: json.RawMessage(`{}`)}
	req.ProgramDigest = req.Program.Digest()
	a, e := s.RegisterAgent(ctx, k, req)
	if e != nil {
		t.Fatal(e)
	}
	if again, e := s.RegisterAgent(ctx, k, req); e != nil || again != a {
		t.Fatal(again, e)
	}
	ev := execution.Submission{Version: 1, EventID: "one", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{"x":1}`)}
	first, e := s.AppendEvent(ctx, k, "a", ev)
	if e != nil {
		t.Fatal(e)
	}
	if again, e := s.AppendEvent(ctx, k, "a", ev); e != nil || again != first {
		t.Fatal(again, e)
	}
	ev.Data = json.RawMessage(`{"x":2}`)
	if _, e := s.AppendEvent(ctx, k, "a", ev); !errors.Is(e, core.ErrConflict) {
		t.Fatal(e)
	}
	in := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: first.Generation, CellID: "local", RoutingGeneration: 1}
	in.Seal()
	next, e := s.NextInput(ctx, in)
	if e != nil || next.Closed || next.Input.Event.ID != "one" {
		t.Fatal(next, e)
	}
	out, e := (program.Scripted{}).Step(ctx, next.Input)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.RecordDecision(ctx, next.Input, out); e != nil {
		t.Fatal(e)
	}
	closed, e := s.NextInput(ctx, in)
	if e != nil || !closed.Closed {
		t.Fatal(closed, e)
	}
	ev.EventID = "two"
	second, e := s.AppendEvent(ctx, k, "a", ev)
	if e != nil || second.Generation != first.Generation+1 {
		t.Fatal(second, e)
	}
	if closed, e = s.NextInput(ctx, in); e != nil || !closed.Closed {
		t.Fatal(closed, e)
	}
	agent, e := s.Agent(ctx, k, "a")
	if e != nil || agent.ActiveGeneration != second.Generation || agent.Cursor != 1 {
		t.Fatal(agent, e)
	}
	if _, e = s.Agent(ctx, core.Scope{OrganizationID: "foreign", ExperimentID: "r"}, "a"); !errors.Is(e, core.ErrNotFound) {
		t.Fatal(e)
	}
}

func registerScript(t *testing.T, s *Store, k core.Scope, id string, script program.Script) {
	t.Helper()
	_, e := s.RegisterAgent(context.Background(), k, execution.Registration{Version: 1, OperationID: id, IdempotencyKey: id, ExpectedRevision: 1, AgentID: id, Program: script, ProgramDigest: script.Digest(), InitialState: json.RawMessage(`{}`)})
	if e != nil {
		t.Fatal(e)
	}
}
func activationFor(k core.Scope, id string, g uint64) execution.Activation {
	a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: id, Generation: g, CellID: "local", RoutingGeneration: 1}
	a.Seal()
	return a
}
func artifactSetup(t *testing.T, s *Store, k core.Scope, id string) execution.Activation {
	t.Helper()
	ctx := context.Background()
	registerScript(t, s, k, id, program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", FromEvent: true, MediaType: "application/json"}}})
	if _, e := s.AppendEvent(ctx, k, id, execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{"answer":42}`)}); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, id, 1)
	decide(t, s, a)
	return a
}
func testArtifactLimits() ArtifactStorageLimits {
	return ArtifactStorageLimits{Objects: 10, Bytes: 1024, TenantObjects: 10, TenantBytes: 1024, RunObjects: 10, RunBytes: 1024, Pending: 4}
}
func decide(t *testing.T, s *Store, a execution.Activation) {
	t.Helper()
	ctx := context.Background()
	n, e := s.NextInput(ctx, a)
	if e != nil || n.Closed || n.Pending {
		t.Fatal(n, e)
	}
	out, e := (program.Scripted{}).Step(ctx, n.Input)
	if e != nil {
		t.Fatal(e)
	}
	for i := range out.Actions {
		out.Actions[i].ID = program.ActionID(n.Input.DecisionID, i)
	}
	if _, e = s.RecordDecision(ctx, n.Input, out); e != nil {
		t.Fatal(e)
	}
}
func TestDispatchReciprocalCancellationAndArtifact(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	for _, id := range []string{"a", "b"} {
		other := "a"
		if id == "a" {
			other = "b"
		}
		registerScript(t, s, k, id, program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: other, FromEvent: true}, {Kind: "artifact", FromEvent: true, MediaType: "application/json"}}})
		if _, e := s.AppendEvent(ctx, k, id, execution.Submission{Version: 1, EventID: "start", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{"witness":true}`)}); e != nil {
			t.Fatal(e)
		}
		decide(t, s, activationFor(k, id, 1))
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, id := range []string{"a", "b"} {
		go func(id string) {
			<-start
			call, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			_, e := s.DispatchAction(call, activationFor(k, id, 1))
			results <- e
		}(id)
	}
	close(start)
	for i := 0; i < 2; i++ {
		if e := <-results; e != nil {
			t.Fatal(e)
		}
	}
	for _, id := range []string{"a", "b"} {
		g, e := s.Agent(ctx, k, id)
		if e != nil || g.NextSequence != 2 {
			t.Fatal(g, e)
		}
	}
	// The next action is an artifact, and its current fence must stop publication.
	if _, e := s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandCancel, ExpectedRevision: 1}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.DispatchAction(ctx, activationFor(k, "a", 1)); e != nil {
		t.Fatal(e)
	}
	var count int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_artifacts`).Scan(&count); e != nil || count != 0 {
		t.Fatal(count, e)
	}
	acts, e := s.Actions(ctx, k, "a", 0, 10)
	if e != nil || len(acts) != 2 || acts[1].Status != "fenced" {
		t.Fatal(acts, e)
	}
	observed, e := s.Agent(ctx, k, "a")
	if e != nil || observed.ObservedRevision != 2 {
		t.Fatal("cancel dispatch observation", observed, e)
	}
	ds, e := s.Decisions(ctx, k, "a", 0, 10)
	if e != nil || len(ds) != 1 {
		t.Fatal(ds, e)
	}
}
func TestArtifactImmutableVerifiedAndLoopBound(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	l := execution.DefaultLimits()
	l.Steps = 3
	if _, e := s.CreateExecution(ctx, k, core.Budget{}, l); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "a", FromEvent: true}, {Kind: "artifact", FromEvent: true, MediaType: "application/json"}}})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{"result":42}`)}); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	for i := 0; i < 3; i++ {
		decide(t, s, a)
		for j := 0; j < 3; j++ {
			if _, e := s.DispatchAction(ctx, a); e != nil {
				t.Fatal(e)
			}
		}
	}
	n, e := s.NextInput(ctx, a)
	if e != nil || !n.Closed {
		t.Fatal(n, e)
	}
	actions, e := s.Actions(ctx, k, "a", 0, 100)
	if e != nil || len(actions) != 6 || actions[4].Reason != "recipient_capacity_exhausted" {
		t.Fatal(actions, e)
	}
	artifact, e := s.Artifact(ctx, k, actions[1].ID)
	if e != nil || string(artifact.Content) != `{"result":42}` {
		t.Fatal(artifact, e)
	}
	if _, e = s.Artifact(ctx, core.Scope{OrganizationID: "foreign", ExperimentID: "r"}, artifact.ID); !errors.Is(e, core.ErrNotFound) {
		t.Fatal(e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE execution_artifacts SET content='tampered' WHERE artifact=$1`, artifact.ID); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Artifact(ctx, k, artifact.ID); !errors.Is(e, core.ErrConflict) {
		t.Fatal("digest verification missing", e)
	}
}

func TestBlockedRetryFencesOldGenerationAndPreservesPending(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
	old := activationFor(k, "a", 1)
	n, e := s.NextInput(ctx, old)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.BlockActivation(ctx, old, "workflow_terminal"); e != nil {
		t.Fatal(e)
	}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: json.RawMessage(`{}`)}); !errors.Is(e, core.ErrConflict) {
		t.Fatal("blocked generation committed", e)
	}
	retry := execution.Retry{Version: 1, OperationID: "retry", IdempotencyKey: "retry", ExpectedRevision: 1, ExpectedGeneration: 1}
	receipt, e := s.RetryAgent(ctx, k, "a", retry)
	if e != nil || receipt.Generation != 2 {
		t.Fatal(receipt, e)
	}
	if again, e := s.RetryAgent(ctx, k, "a", retry); e != nil || again != receipt {
		t.Fatal(again, e)
	}
	if n, e = s.NextInput(ctx, old); e != nil || !n.Closed {
		t.Fatal(n, e)
	}
	decide(t, s, activationFor(k, "a", 2))
	g, e := s.Agent(ctx, k, "a")
	if e != nil || g.Cursor != 1 || g.ActiveGeneration != 2 {
		t.Fatal(g, e)
	}
}

func TestInputByteIdentityIsPreserved(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	p := program.Script{Version: "scripted/v1", CopyEvent: true}
	r := execution.Registration{Version: 1, OperationID: "reg", IdempotencyKey: "reg", ExpectedRevision: 1, AgentID: "a", Program: p, ProgramDigest: p.Digest(), InitialState: json.RawMessage(`{ "value":1}`)}
	if _, e := s.RegisterAgent(ctx, k, r); e != nil {
		t.Fatal(e)
	}
	r.InitialState = json.RawMessage(`{"value":1}`)
	if _, e := s.RegisterAgent(ctx, k, r); !errors.Is(e, core.ErrConflict) {
		t.Fatal("changed state bytes reconciled", e)
	}
	sub := execution.Submission{Version: 1, EventID: "event", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{ "value":1}`)}
	if _, e := s.AppendEvent(ctx, k, "a", sub); e != nil {
		t.Fatal(e)
	}
	sub.Data = json.RawMessage(`{"value":1}`)
	if _, e := s.AppendEvent(ctx, k, "a", sub); !errors.Is(e, core.ErrConflict) {
		t.Fatal("changed event bytes reconciled", e)
	}
	n, e := s.NextInput(ctx, activationFor(k, "a", 1))
	if e != nil || string(n.Input.Event.Data) != `{ "value":1}` {
		t.Fatal(n, e)
	}
}

func TestMissingRecipientIsTerminalActionFailure(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "missing", FromEvent: true}, {Kind: "finish"}}})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
	a := activationFor(k, "a", 1)
	decide(t, s, a)
	for i := 0; i < 3; i++ {
		if _, e := s.DispatchAction(ctx, a); e != nil {
			t.Fatal(e)
		}
	}
	actions, e := s.Actions(ctx, k, "a", 0, 10)
	if e != nil || actions[0].Status != "failed" || actions[0].Reason != "recipient_missing" {
		t.Fatal(actions, e)
	}
	if e = s.BlockActivation(ctx, a, "progression_failed"); e != nil {
		t.Fatal(e)
	}
	if _, e = s.RetryAgent(ctx, k, "a", execution.Retry{Version: 1, OperationID: "retry", IdempotencyKey: "retry", ExpectedRevision: 1, ExpectedGeneration: 1}); !errors.Is(e, core.ErrConflict) {
		t.Fatal("finish reactivated after later failure", e)
	}
}

func TestRegistrationDerivesDigestAndNormalizesReplay(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	p := program.Script{Version: "scripted/v1", CopyEvent: true}
	r := execution.Registration{Version: 1, OperationID: "reg", IdempotencyKey: "reg", ExpectedRevision: 1, AgentID: "a", Program: p, InitialState: json.RawMessage(`{}`)}
	first, e := s.RegisterAgent(ctx, k, r)
	if e != nil {
		t.Fatal("omitted digest should derive", e)
	}
	if first.ProgramDigest != p.Digest() {
		t.Fatal(first)
	}
	r.ProgramDigest = p.Digest()
	again, e := s.RegisterAgent(ctx, k, r)
	if e != nil || first != again {
		t.Fatal(first, again, e)
	}
	g, e := s.Agent(ctx, k, "a")
	if e != nil || g.ProgramDigest != p.Digest() {
		t.Fatal(g, e)
	}
	r.ProgramDigest = "wrong"
	if _, e = s.RegisterAgent(ctx, k, r); !errors.Is(e, core.ErrInvalid) {
		t.Fatal(e)
	}
	r.ProgramDigest = ""
	r.Program.Actions = []program.Instruction{{Kind: "finish"}}
	if _, e = s.RegisterAgent(ctx, k, r); !errors.Is(e, core.ErrConflict) {
		t.Fatal("changed program accepted", e)
	}
}

func TestConcurrentDecisionReturnsOriginalAfterAgentLock(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{"value":1}`)})
	n, e := s.NextInput(ctx, activationFor(k, "a", 1))
	if e != nil {
		t.Fatal(e)
	}
	holder, e := s.pool.Begin(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer holder.Rollback(context.Background())
	if _, e = holder.Exec(ctx, `SELECT agent FROM agent_states FOR UPDATE`); e != nil {
		t.Fatal(e)
	}
	results := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func() {
			_, e := s.RecordDecision(ctx, n.Input, program.Output{State: n.Input.Event.Data})
			results <- e
		}()
	}
	// All writers must have missed the first journal read before they queue at
	// the same agent lock. This reproduces an overlapping timed-out activity.
	for {
		var waiting int
		e = s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE 'SELECT program_digest,program_version,state,state_version,%'`).Scan(&waiting)
		if e != nil {
			t.Fatal(e)
		}
		if waiting >= 3 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if e = holder.Commit(ctx); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 3; i++ {
		if e = <-results; e != nil {
			t.Fatal("same decision retry conflicted after lock", e)
		}
	}
	g, e := s.Agent(ctx, k, "a")
	if e != nil || g.Cursor != 1 || g.StateVersion != 1 {
		t.Fatal(g, e)
	}
}

// drainBlockedRetries runs the automatic retry lane of the store one time. It finds the lane in the same way
// as Dispatcher.RunMaintenance does.
func drainBlockedRetries(ctx context.Context, s *Store) error {
	lane, ok := any(s).(interface {
		DrainBlockedRetries(context.Context) error
	})
	if !ok {
		return errors.New("the store has no automatic retry lane")
	}
	return lane.DrainBlockedRetries(ctx)
}

// blockedRetryDue ends the lease of each blocked row that the lane did not end. A test does not wait 30 s.
func blockedRetryDue(t *testing.T, s *Store) {
	t.Helper()
	if _, e := s.pool.Exec(context.Background(), `UPDATE agent_activations SET check_at=clock_timestamp()-interval '1 second' WHERE check_at<'infinity'`); e != nil {
		t.Fatal(e)
	}
}

// An agent gets at most three automatic retries for the life of its run. After that the block stays, and the
// manual route still works.
func TestAutomaticRetryStopsAtThreePerAgent(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
	for g := uint64(1); g <= 4; g++ {
		if e := s.BlockActivation(ctx, activationFor(k, "a", g), "progression_failed"); e != nil {
			t.Fatal(g, e)
		}
		blockedRetryDue(t, s)
		e := drainBlockedRetries(ctx, s)
		agent, _ := s.Agent(ctx, k, "a")
		if g <= 3 && (e != nil || agent.Status != "active" || agent.ActiveGeneration != g+1) {
			t.Fatalf("block %d got no automatic retry: status=%s generation=%d error=%v", g, agent.Status, agent.ActiveGeneration, e)
		}
		if g == 4 && (e != nil || agent.Status != "blocked" || agent.Reason != "progression_failed" || agent.ActiveGeneration != 4) {
			t.Fatalf("block 4 got an automatic retry: status=%s generation=%d error=%v", agent.Status, agent.ActiveGeneration, e)
		}
	}
	var automatic int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_retries WHERE operation LIKE 'auto-retry-%'`).Scan(&automatic); e != nil || automatic != 3 {
		t.Fatal("automatic retries", automatic, e)
	}
	// The lane ended the row of the fourth block. No later pass selects it.
	blockedRetryDue(t, s)
	if e := drainBlockedRetries(ctx, s); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("the lane selected an ended row", e)
	}
	receipt, e := s.RetryAgent(ctx, k, "a", execution.Retry{Version: 1, OperationID: "manual", IdempotencyKey: "manual", ExpectedRevision: 1, ExpectedGeneration: 4})
	if e != nil || receipt.Generation != 5 {
		t.Fatal("the manual route is closed", receipt, e)
	}
}

// Guard: the lane retries a block with the reason progression_failed only, and RetryAgent keeps each of its
// refusals. No case below gets a new activation, a wakeup or a retry row.
func TestAutomaticRetryScope(t *testing.T) {
	for _, c := range []string{"workflow_terminal", "duration_exhausted", "past_duration_limit", "fenced", "paused", "recovery_hold", "oci", "superseded"} {
		t.Run(c, func(t *testing.T) {
			ctx := context.Background()
			var s *Store
			var a execution.Activation
			if c == "oci" {
				// The step has an attempt. TestRetryOfAnAgentWithNoStartedStep has the other case.
				var in program.Input
				s, _, a, in = runtimeInput(t)
				if _, _, e := s.RemoteStepProgress(ctx, a, in); e != nil {
					t.Fatal(e)
				}
			} else {
				s, _ = database(t)
				a = activationFor(core.Scope{OrganizationID: "o", ExperimentID: "r"}, "a", 1)
				s.Create(ctx, a.Scope, core.Budget{})
				registerScript(t, s, a.Scope, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
				s.AppendEvent(ctx, a.Scope, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
			}
			exec := func(sql string) {
				t.Helper()
				if _, e := s.pool.Exec(ctx, sql); e != nil {
					t.Fatal(e)
				}
			}
			reason := "progression_failed"
			var e error
			switch c {
			case "workflow_terminal":
				reason = c
				e = s.BlockActivation(ctx, a, reason)
			case "duration_exhausted":
				// NextInput gives this reason when the duration limit of the run is over.
				reason = c
				exec(`UPDATE experiments SET execution_created_at=execution_created_at-interval '2 days'`)
				_, e = s.NextInput(ctx, a)
			default:
				e = s.BlockActivation(ctx, a, reason)
			}
			if e != nil {
				t.Fatal(e)
			}
			switch c {
			case "past_duration_limit":
				exec(`UPDATE experiments SET execution_created_at=execution_created_at-interval '2 days'`)
			case "fenced":
				_, e = s.Accept(ctx, a.Scope, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", ExpectedRevision: 1, Kind: core.CommandCancel, Payload: []byte(`{}`)})
			case "paused":
				_, e = s.Accept(ctx, a.Scope, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`))
			case "recovery_hold":
				exec(`UPDATE recovery_authority SET held=true`)
			case "superseded":
				_, e = s.RetryAgent(ctx, a.Scope, "a", execution.Retry{Version: 1, OperationID: "manual", IdempotencyKey: "manual", ExpectedRevision: 1, ExpectedGeneration: 1})
			}
			if e != nil {
				t.Fatal(e)
			}
			rows := func() (n [3]int, status, why string) {
				t.Helper()
				if e := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_activations),(SELECT count(*) FROM agent_wakeups),(SELECT count(*) FROM execution_retries),status,reason FROM agent_states WHERE agent='a'`).Scan(&n[0], &n[1], &n[2], &status, &why); e != nil {
					t.Fatal(e)
				}
				return
			}
			before, status, why := rows()
			if c != "superseded" && (status != "blocked" || why != reason) {
				t.Fatal("precondition: blocked agent", status, why)
			}
			for pass := 0; pass < 3; pass++ {
				// The test makes each row due again, also a row that the lane ended.
				exec(`UPDATE agent_activations SET check_at=clock_timestamp()-interval '1 second'`)
				_ = drainBlockedRetries(ctx, s)
			}
			if after, now, _ := rows(); after != before || now != status {
				t.Fatalf("automatic retry out of scope: rows %v then %v, status %s then %s", before, after, status, now)
			}
		})
	}
}

// A refusal of RetryAgent ends the automatic path for that block. The lane does not try the block again
// after the cause of the refusal is gone. The manual route stays.
func TestRefusedAutomaticRetryEndsItsBlock(t *testing.T) {
	for _, c := range []string{"paused", "recovery_hold"} {
		t.Run(c, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
			s.Create(ctx, k, core.Budget{})
			registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
			s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
			if e := s.BlockActivation(ctx, activationFor(k, "a", 1), "progression_failed"); e != nil {
				t.Fatal(e)
			}
			revision := uint64(1)
			var e error
			if c == "paused" {
				_, e = s.Accept(ctx, k, policyCommand("pause", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`))
			} else {
				_, e = s.pool.Exec(ctx, `UPDATE recovery_authority SET held=true`)
			}
			if e != nil {
				t.Fatal(e)
			}
			blockedRetryDue(t, s)
			if e = drainBlockedRetries(ctx, s); e != nil {
				t.Fatal("a refusal must end the row with no error", e)
			}
			if c == "paused" {
				_, e = s.Accept(ctx, k, policyCommand("resume", 2, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`))
				revision = 3
			} else {
				_, e = s.pool.Exec(ctx, `UPDATE recovery_authority SET held=false`)
			}
			if e != nil {
				t.Fatal(e)
			}
			blockedRetryDue(t, s)
			if e = drainBlockedRetries(ctx, s); !errors.Is(e, core.ErrNotFound) {
				t.Fatal("the lane tried an ended block again", e)
			}
			if g, e := s.Agent(ctx, k, "a"); e != nil || g.Status != "blocked" || g.ActiveGeneration != 1 {
				t.Fatal(g.Status, g.ActiveGeneration, e)
			}
			receipt, e := s.RetryAgent(ctx, k, "a", execution.Retry{Version: 1, OperationID: "manual", IdempotencyKey: "manual", ExpectedRevision: revision, ExpectedGeneration: 1})
			if e != nil || receipt.Generation != 2 {
				t.Fatal("the manual route is closed", receipt, e)
			}
		})
	}
}

// Another command can commit a new revision of the run between the read of the lane and its retry. RetryAgent
// then gives a conflict. That conflict does not end the row. The lease brings the row back, the lane reads the
// new revision, and the agent leaves the blocked state.
func TestAutomaticRetryOutlastsRevisionRace(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
	if e := s.BlockActivation(ctx, activationFor(k, "a", 1), "progression_failed"); e != nil {
		t.Fatal(e)
	}
	blockedRetryDue(t, s)
	// The holder stands for a command that commits a new revision. Its row lock stops RetryAgent after the
	// lane read the old revision.
	holder, e := s.pool.Begin(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer holder.Rollback(context.Background())
	if _, e = holder.Exec(ctx, `UPDATE experiments SET revision=revision+1`); e != nil {
		t.Fatal(e)
	}
	first := make(chan error, 1)
	go func() { first <- drainBlockedRetries(ctx, s) }()
	for {
		var waiting int
		if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE '%FROM experiments%FOR SHARE'`).Scan(&waiting); e != nil {
			t.Fatal(e)
		}
		if waiting == 1 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("the retry of the lane did not reach the row lock: ", ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if e = holder.Commit(ctx); e != nil {
		t.Fatal(e)
	}
	raced := <-first
	var retries int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_retries`).Scan(&retries); e != nil || retries != 0 {
		t.Fatal("control: the first pass did not lose the revision race", retries, e, raced)
	}
	blockedRetryDue(t, s)
	e = drainBlockedRetries(ctx, s)
	agent, _ := s.Agent(ctx, k, "a")
	if e != nil || agent.Status != "active" || agent.ActiveGeneration != 2 {
		t.Fatalf("the agent stays blocked after a revision race: status=%s generation=%d first pass=%v next pass=%v", agent.Status, agent.ActiveGeneration, raced, e)
	}
}

// Guard: a blocked row of a generation that is not the active generation ends on its first pass. If it did not,
// each later pass would get the same conflict from RetryAgent, and the row would come back each 30 s.
func TestAutomaticRetryEndsRowOfOldGeneration(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	s.Create(ctx, k, core.Budget{})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
	if e := s.BlockActivation(ctx, activationFor(k, "a", 1), "progression_failed"); e != nil {
		t.Fatal(e)
	}
	if _, e := s.RetryAgent(ctx, k, "a", execution.Retry{Version: 1, OperationID: "manual", IdempotencyKey: "manual", ExpectedRevision: 1, ExpectedGeneration: 1}); e != nil {
		t.Fatal(e)
	}
	blockedRetryDue(t, s)
	first := drainBlockedRetries(ctx, s)
	var ended bool
	var state string
	if e := s.pool.QueryRow(ctx, `SELECT check_at='infinity',state FROM agent_activations WHERE generation=1`).Scan(&ended, &state); e != nil || !ended || state != "blocked" {
		t.Fatalf("the row of the old generation did not end: ended=%v state=%s pass=%v error=%v", ended, state, first, e)
	}
	blockedRetryDue(t, s)
	if e := drainBlockedRetries(ctx, s); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("the lane selected an ended row", e)
	}
	agent, _ := s.Agent(ctx, k, "a")
	var automatic int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_retries WHERE operation LIKE 'auto-retry-%'`).Scan(&automatic); e != nil || automatic != 0 || agent.Status != "active" || agent.ActiveGeneration != 2 {
		t.Fatal("the lane changed an agent that is not blocked", automatic, agent.Status, agent.ActiveGeneration, e)
	}
}

// A deployment after a restore has an admission namespace. RetryAgent then reads the recovery scope of the run.
// An error of that read is a refusal only when the run has no scope row. Each other error, for example a lost
// connection, keeps the lease of the block, and the agent leaves the blocked state on a later pass.
func TestAutomaticRetryOutlastsRecoveryScopeReadError(t *testing.T) {
	for _, c := range []string{"read error", "no scope row"} {
		t.Run(c, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			exec := func(sql string) {
				t.Helper()
				if _, e := s.pool.Exec(ctx, sql); e != nil {
					t.Fatal(e)
				}
			}
			exec(`UPDATE recovery_authority SET admission_namespace='ns'`)
			if e := s.ConfigureRecovery(ctx, recovery.Activation{Deployment: fixtureActivation().Deployment, Epoch: 1, Namespace: "ns"}); e != nil {
				t.Fatal(e)
			}
			k := core.Scope{OrganizationID: "o", ExperimentID: "ns-r"}
			if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
				t.Fatal(e)
			}
			registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
			s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)})
			if e := s.BlockActivation(ctx, activationFor(k, "a", 1), "progression_failed"); e != nil {
				t.Fatal(e)
			}
			blockedRetryDue(t, s)
			if c == "no scope row" {
				// Guard: a run with no scope row has no authority. That refusal ends the row.
				exec(`DELETE FROM recovery_scopes`)
				first := drainBlockedRetries(ctx, s)
				var ended bool
				if e := s.pool.QueryRow(ctx, `SELECT check_at='infinity' FROM agent_activations WHERE generation=1`).Scan(&ended); e != nil || !ended || first != nil {
					t.Fatal("a run with no scope row did not end the row", ended, first, e)
				}
				return
			}
			// The fault: the table is away for one pass, so the read gives an error that is not "no row".
			exec(`ALTER TABLE recovery_scopes RENAME TO recovery_scopes_away`)
			first := drainBlockedRetries(ctx, s)
			exec(`ALTER TABLE recovery_scopes_away RENAME TO recovery_scopes`)
			blockedRetryDue(t, s)
			e := drainBlockedRetries(ctx, s)
			agent, _ := s.Agent(ctx, k, "a")
			if first == nil || e != nil || agent.Status != "active" || agent.ActiveGeneration != 2 {
				t.Fatalf("a read error ended the automatic retry: status=%s generation=%d first pass=%v next pass=%v", agent.Status, agent.ActiveGeneration, first, e)
			}
		})
	}
}
