package postgres

import (
	"encoding/json"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"go.temporal.io/sdk/converter"
	"os"
	"testing"
	"time"
)

func TestRealTwoRolloversAfterCommittedDecisionProcessKill(t *testing.T) {
	s, dsn, ctx, tc := activationServices(t)
	k := core.Scope{OrganizationID: "o", ExperimentID: "rollovers"}
	limits := execution.DefaultLimits()
	limits.PendingEvents = 40
	if _, e := s.CreateExecution(ctx, k, core.Budget{}, limits); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", FromEvent: true, MediaType: "application/json"}}})
	for i := 0; i < 34; i++ {
		if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: fmt.Sprint(i), ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(fmt.Sprintf(`{ "step" : %d }`, i))}); e != nil {
			t.Fatal(e)
		}
	}
	a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	a.Seal()
	address := os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS")
	first := startWorkerProcessWithGate(t, ctx, dsn, s.cell, address, "rollover")
	defer first.stop()
	dispatcher := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "rollover", Lease: 3 * time.Second}
	if e := dispatcher.Once(ctx); e != nil {
		t.Fatal(e)
	}
	desc, e := tc.DescribeWorkflowExecution(ctx, a.ID(), "")
	if e != nil {
		t.Fatal(e)
	}
	firstRun := desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	select {
	case <-first.committed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var decisions, pending, delivered int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions); e != nil || decisions != 16 {
		t.Fatal("commit barrier not at rollover boundary", decisions, e)
	}
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM proposed_actions WHERE state='pending'`).Scan(&pending); e != nil || pending != 1 {
		t.Fatal(pending, e)
	}
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM proposed_actions WHERE state='delivered'`).Scan(&delivered); e != nil || delivered != 15 {
		t.Fatal(delivered, e)
	}
	first.stop()
	replacement := startWorkerProcess(t, ctx, dsn, s.cell, address, false)
	defer replacement.stop()
	if e = tc.GetWorkflow(ctx, a.ID(), firstRun).Get(ctx, nil); e != nil {
		t.Fatal(e)
	}
	g, e := s.Agent(ctx, k, "a")
	if e != nil || g.Cursor != 34 || g.StateVersion != 34 || g.ActiveGeneration != 0 || string(g.State) != `{ "step" : 33 }` {
		t.Fatal(g, e)
	}
	ds, e := s.Decisions(ctx, k, "a", 0, 100)
	if e != nil || len(ds) != 34 {
		t.Fatal(len(ds), e)
	}
	actions, e := s.Actions(ctx, k, "a", 0, 100)
	if e != nil || len(actions) != 34 {
		t.Fatal(len(actions), e)
	}
	for i, d := range ds {
		expected := program.DecisionID(a.ID(), uint64(i))
		if d.ID != expected || d.Cursor != uint64(i) || d.Input.StateVersion != uint64(i) {
			t.Fatal("decision identity/cursor changed", i, d.ID, d.Cursor, d.Input.StateVersion)
		}
		action := actions[i]
		if action.ID != program.ActionID(expected, 0) || action.DecisionID != expected || action.Status != "delivered" {
			t.Fatal("action identity/disposition changed", i, action)
		}
		artifact, e := s.Artifact(ctx, k, action.ID)
		want := fmt.Sprintf(`{ "step" : %d }`, i)
		if e != nil || string(artifact.Content) != want || artifact.Digest != program.Digest([]byte(want)) {
			t.Fatal(i, artifact, e)
		}
	}
	// Follow the actual chain through both continuation events. Each event supplies
	// its successor run and exact unchanged activation arguments independently.
	run := firstRun
	transitions := 0
	runs := map[string]bool{}
	for {
		if runs[run] {
			t.Fatal("workflow chain cycle")
		}
		runs[run] = true
		next := ""
		history := tc.GetWorkflowHistory(ctx, a.ID(), run, false, 0)
		for history.HasNext() {
			event, e := history.Next()
			if e != nil {
				t.Fatal(e)
			}
			if attr := event.GetWorkflowExecutionContinuedAsNewEventAttributes(); attr != nil {
				var actual execution.Activation
				if e = converter.GetDefaultDataConverter().FromPayloads(attr.Input, &actual); e != nil || actual != a {
					t.Fatal(actual, e)
				}
				next = attr.NewExecutionRunId
				transitions++
			}
		}
		if next == "" {
			break
		}
		if transitions > 3 {
			t.Fatal("unexpected unbounded rollover chain")
		}
		run = next
	}
	if transitions != 2 || len(runs) != 3 {
		t.Fatal("required two real continuations absent", transitions, len(runs))
	}
	t.Logf("rollover crash witness:16 decisions committed before SIGKILL;34 final stable decisions/actions/artifacts; %d continuation transitions across %d actual runs", transitions, len(runs))
}
