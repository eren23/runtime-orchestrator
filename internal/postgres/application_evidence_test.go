package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// Scenario: application model evidence joins a delivered action to its consuming
// event. A conflicting external preplay must never coexist with delivered state.
// Witness: actual PostgreSQL inbox/action/result rows; provider is a local double.
// Deadline: bounded test context. Cleanup: database(t) drops its isolated schema.
// This establishes the ledger join, not authenticated generic event senders.
func TestApplicationGatewayEvidenceRejectsConflictingPreplay(t *testing.T) {
	for _, preplay := range []bool{false, true} {
		t.Run(map[bool]string{false: "genuine", true: "conflicting-preplay"}[preplay], func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			in, cfg, _, activation := progressV2RuntimeInput(t, s)
			policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", Recipients: []string{"a"}, GatewayTargets: []string{"model"}, GatewayUses: 1})
			if _, err := s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1 WHERE agent='a'`, policy); err != nil {
				t.Fatal(err)
			}
			cfg.Provider.(*runtimeProvider).launch.output = runtimewire.OutputBytes(program.Output{Version: 2, State: []byte(`{}`), Actions: []program.Action{{Kind: "gateway", Recipient: "a", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(`{"input":"bounded application prompt"}`), Maximum: core.Budget{Micros: 5}}}}})
			out, pr, err := runtimeStepToEnd(ctx, s, activation, in)
			if err != nil || pr.State != runtimewire.Completed {
				t.Fatal(pr, err)
			}
			out, err = s.RecordDecision(ctx, in, out)
			if err != nil {
				t.Fatal(err)
			}
			action := out.Actions[0]
			if preplay {
				_, err = s.AppendEvent(ctx, in.Scope, "a", execution.Submission{Version: 1, EventID: action.ID, Kind: "gateway_result", ExpectedRevision: 1, Data: []byte(`{"reply":"forged"}`)})
				if err != nil {
					t.Fatal("preplay precondition", err)
				}
			}
			g := &gatewayFixture{}
			if err = s.ConfigureGateways(ctx, []runtimewire.GatewayConfig{{ProgressVersion: 1, ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Transport: progressGatewayDouble{g}, Reconcile: true}}); err != nil {
				t.Fatal(err)
			}
			if p, err := s.DispatchActionProgress(ctx, activation); err != nil || p.State == runtimewire.Completed {
				t.Fatal("expected retained lost-response uncertainty", p, err)
			}
			_, err = s.DispatchActionProgress(ctx, activation)
			if preplay && !errors.Is(err, core.ErrConflict) {
				t.Fatal("forged event delivered", err)
			}
			if !preplay && err != nil {
				t.Fatal("positive delivery", err)
			}
			var state string
			var resultPresent bool
			var events int
			if err = s.pool.QueryRow(ctx, `SELECT a.state,g.result IS NOT NULL,(SELECT count(*) FROM agent_inbox WHERE agent='a' AND event=$1) FROM proposed_actions a JOIN gateway_attempts g USING(org,run,agent,action) WHERE a.action=$1`, action.ID).Scan(&state, &resultPresent, &events); err != nil {
				t.Fatal(err)
			}
			if resultPresent != true || events != 1 || (state == "delivered") == preplay || g.calls != 1 || g.lookups != 1 {
				t.Fatal(state, resultPresent, events, g.calls, g.lookups)
			}
			if !preplay {
				next, err := s.NextInput(ctx, activation)
				if err != nil || next.Input.Event.ID != action.ID || string(next.Input.Event.Data) != ` {"reply":42} ` {
					t.Fatal("positive exact event join", err)
				}
			}
			t.Logf("preplay=%v action=%s retained_result=%v event_count=%d invoke=%d lookup=%d", preplay, state, resultPresent, events, g.calls, g.lookups)
		})
	}
}

// A fake model provider supplies real retained token usage. Count's separate
// financial hold remains unknown; known generation tokens can still fund a
// second call from the original allocation. No provider network is contacted.
func TestApplicationSuccessiveModelCallsRetainCountLiability(t *testing.T) {
	for _, overallocate := range []bool{false, true} {
		t.Run(map[bool]string{false: "remaining-allocation", true: "over-allocation"}[overallocate], func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			k := core.Scope{OrganizationID: "org", ExperimentID: "application-model"}
			if _, err := s.Create(ctx, k, core.Budget{Tokens: 10000, Micros: 500000}); err != nil {
				t.Fatal(err)
			}
			activation := registerProgress(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
			policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", Recipients: []string{"a"}, GatewayTargets: []string{"model"}, GatewayUses: 8})
			if _, err := s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1 WHERE agent='a'`, policy); err != nil {
				t.Fatal(err)
			}
			fake := &modelWitness{}
			modelAdapter(t, s, fake)
			if _, err := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); err != nil {
				t.Fatal(err)
			}
			remaining := int64(10000)
			for call := 0; call < 2; call++ {
				next, err := s.NextInput(ctx, activation)
				if err != nil {
					t.Fatal(err)
				}
				maximum := remaining
				if overallocate && call == 1 {
					maximum = 10000
				}
				proposal := program.Action{ID: program.ActionID(next.Input.DecisionID, 0), Kind: "gateway", Recipient: "a", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(`{"input":"application continuation"}`), Maximum: core.Budget{Tokens: maximum, Micros: 100000}}}
				if _, err = s.RecordDecision(ctx, next.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{proposal}}); err != nil {
					t.Fatal(err)
				}
				_, first := s.DispatchAction(ctx, activation)
				if overallocate && call == 1 {
					if !errors.Is(first, core.ErrExhausted) {
						t.Fatal("over-allocation admitted", first)
					}
					break
				}
				if _, err = s.DispatchAction(ctx, activation); err != nil {
					t.Fatal("model reconciliation", first, err)
				}
				action, err := s.Action(ctx, k, "a", proposal.ID)
				if err != nil || action.Status != "delivered" {
					t.Fatal("model delivery", action.Status, err)
				}
				view, err := s.AttemptMetadata(ctx, k, "a", "gateway", proposal.ID, 1, "")
				if err != nil {
					t.Fatal(err)
				}
				usage := view[0]["settled_usage"].(map[string]int64)
				if usage["tokens"] != 130 || view[0]["billing_final"] != false {
					t.Fatal("generation usage vs financial finality", view)
				}
				remaining -= usage["tokens"]
			}
			callsExpected := int64(2)
			if overallocate {
				callsExpected = 1
			}
			var calls, input, output, held, countHolds int64
			if err := s.pool.QueryRow(ctx, `SELECT calls,used_input,used_output,held_micros,(SELECT count(*) FROM effects WHERE state='unknown' AND operation LIKE '%-count') FROM model_run_usage`).Scan(&calls, &input, &output, &held, &countHolds); err != nil {
				t.Fatal(err)
			}
			if calls != callsExpected || input != 100*calls || output != 30*calls || held != 10*calls || countHolds != calls {
				t.Fatal(calls, input, output, held, countHolds)
			}
			t.Logf("calls=%d input=%d output=%d held_count_micros=%d unknown_count_effects=%d remaining_tokens=%d", calls, input, output, held, countHolds, remaining)
		})
	}
}

// progressGatewayDouble serves gatewayFixture on progress version 1: the Invoke reply is lost, and the Lookup gives
// the completed result.
type progressGatewayDouble struct{ *gatewayFixture }

func (g progressGatewayDouble) InvokeProgress(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	r, e := g.Invoke(ctx, q)
	return runtimewire.GatewayProgress{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed, Deadline: *q.Deadline}, Result: r}, e
}
func (g progressGatewayDouble) LookupProgress(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	r, e := g.Lookup(ctx, q)
	return runtimewire.GatewayProgress{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Completed, Deadline: *q.Deadline}, Result: r}, e
}
