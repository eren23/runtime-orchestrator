package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"testing"
	"time"
)

type gatewayFixture struct {
	calls, lookups int
	request        runtimewire.GatewayRequest
}

func (g *gatewayFixture) Invoke(_ context.Context, r runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	g.calls++
	g.request = r
	return runtimewire.GatewayResult{}, runtimewire.ErrUnknown
}
func (g *gatewayFixture) Lookup(_ context.Context, r runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	g.lookups++
	if r.Key != g.request.Key {
		return runtimewire.GatewayResult{}, core.ErrConflict
	}
	body := []byte(` {"reply":42} `)
	return runtimewire.GatewayResult{Key: r.Key, Digest: r.Digest, Response: body, ResponseDigest: program.Digest(body), Usage: core.Budget{Micros: 2}}, nil
}
func TestGatewayLostReplyDoesNotReinvokeAndUsesExplicitGrant(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Micros: 20})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)})
	a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	a.Seal()
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	proposal := program.Action{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "gateway", Recipient: "b", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(` {"q":"hello"} `), Maximum: core.Budget{Micros: 5}}}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{proposal}}); e != nil {
		t.Fatal(e)
	}
	g := &gatewayFixture{}
	if e = s.ConfigureGateways(context.Background(), []runtimewire.GatewayConfig{{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Transport: g, Reconcile: true}}); e != nil {
		t.Fatal(e)
	}
	// Worker alone grants no gateway access: the current authority gate refuses.
	if _, e = s.dispatchGateway(ctx, a, proposal); !errors.Is(e, core.ErrDenied) {
		t.Fatal("worker acquired gateway authority", e)
	}
	policy := core.AgentPolicy{Role: "worker", GatewayTargets: []string{"model"}, GatewayUses: 1}
	b, _ := json.Marshal(policy)
	s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1 WHERE agent='a'`, b)
	if _, e = s.DispatchAction(ctx, a); e == nil || g.calls != 1 {
		t.Fatal("lost reply missing", e, g.calls)
	}
	if _, e = s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	var count int
	s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&count)
	x, _ := s.Get(ctx, k)
	if count != 1 || g.calls != 1 || g.lookups != 1 || x.Used.Micros != 2 || x.Reserved.Micros != 0 {
		t.Fatal(count, g.calls, g.lookups, x)
	}
	if _, e = s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	if g.calls != 1 {
		t.Fatal("repeat invoked")
	}
	if _, e = (&execution.Activities{Store: s}).ExecutionDecideScheduled(ctx, execution.ProgressStepInput{Activation: a, Step: execution.StepInput{Input: n.Input}}); e != nil {
		t.Fatal(e)
	}
	replay, found, err := s.ReadDecision(ctx, n.Input)
	if err != nil || !found || !bytes.Equal(replay.Actions[0].Gateway.Arguments, proposal.Gateway.Arguments) {
		t.Fatal("gateway journal replay", replay, found, err)
	}
	if _, e = s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	if g.calls != 1 || g.lookups != 1 {
		t.Fatal("journal replay repeated gateway", g.calls, g.lookups)
	}
	view, e := s.AttemptMetadata(ctx, k, "a", "gateway", proposal.ID, 20, "")
	if e != nil || len(view) != 1 || view[0]["result_present"] != true {
		t.Fatal(view, e)
	}
	raw, _ := json.Marshal(view)
	if bytes.Contains(raw, []byte("hello")) || bytes.Contains(raw, []byte("Arguments")) {
		t.Fatal("gateway input leaked")
	}
	foreign := k
	foreign.OrganizationID = "elsewhere"
	if _, e = s.AttemptMetadata(ctx, foreign, "a", "gateway", proposal.ID, 20, ""); e == nil {
		t.Fatal("foreign gateway read")
	}
}
func TestGatewayConfigurationImmutableAcrossRestart(t *testing.T) {
	s, dsn := database(t)
	g := &gatewayFixture{}
	cfg := runtimewire.GatewayConfig{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Reconcile: true, Transport: g}
	if e := s.ConfigureGateways(context.Background(), []runtimewire.GatewayConfig{cfg}); e != nil {
		t.Fatal(e)
	}
	reopened, e := Open(context.Background(), dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, reopened)
	defer reopened.Close()
	cfg.Maximum.Micros = 6
	if e = reopened.ConfigureGateways(context.Background(), []runtimewire.GatewayConfig{cfg}); !errors.Is(e, core.ErrConflict) {
		t.Fatal("mutable target admitted", e)
	}
}

func TestGatewayUnknownWithoutReconciliationRetainsExposure(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Micros: 5})
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)})
	a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
	a.Seal()
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	p := program.Action{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "gateway", Recipient: "b", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(`{}`), Maximum: core.Budget{Micros: 5}}}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{p}}); e != nil {
		t.Fatal(e)
	}
	policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", GatewayTargets: []string{"model"}, GatewayUses: 1})
	s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1 WHERE agent='a'`, policy)
	g := &gatewayFixture{}
	s.ConfigureGateways(ctx, []runtimewire.GatewayConfig{{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Transport: g}})
	for i := 0; i < 2; i++ {
		if _, e = s.DispatchAction(ctx, a); !errors.Is(e, runtimewire.ErrUnknown) {
			t.Fatal(e)
		}
	}
	x, _ := s.Get(ctx, k)
	var inputs int
	s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&inputs)
	if g.calls != 1 || g.lookups != 0 || x.Reserved.Micros != 5 || inputs != 0 {
		t.Fatal(g.calls, g.lookups, x, inputs)
	}
}

// A recorded proposal is not a grant: revocation accepted at the named
// pre-dispatch seam must defeat the current gateway authority check.
func TestGatewayRecordedActionPolicyRevocationBeforeDispatch(t *testing.T) {
	for _, revoke := range []bool{false, true} {
		name := "authorized_control"
		if revoke {
			name = "revoked_before_dispatch"
		}
		t.Run(name, func(t *testing.T) {
			s, dsn := database(t)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
			if _, e := s.Create(ctx, k, core.Budget{Micros: 20}); e != nil {
				t.Fatal(e)
			}
			registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
			registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
			grant, e := s.Accept(ctx, k, policyCommand("grant", 1, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","gateway_targets":["model"],"gateway_uses":1}}`))
			if e != nil || grant.Revision != 2 {
				t.Fatal(grant, e)
			}
			if _, e = s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "start", ExpectedRevision: 2, Data: []byte(`{}`)}); e != nil {
				t.Fatal(e)
			}
			a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
			a.Seal()
			n, e := s.NextInput(ctx, a)
			if e != nil {
				t.Fatal(e)
			}
			p := program.Action{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "gateway", Recipient: "b", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(` {"q":"recorded before revocation"} `), Maximum: core.Budget{Micros: 5}}}
			if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{p}}); e != nil {
				t.Fatal(e)
			}
			target := &gatewayFixture{}
			if e = s.ConfigureGateways(ctx, []runtimewire.GatewayConfig{{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Transport: target, Reconcile: true}}); e != nil {
				t.Fatal(e)
			}
			witness, e := Open(ctx, dsn)
			if e != nil {
				t.Fatal(e)
			}
			bindFixtureRecovery(t, witness)
			defer witness.Close()
			var before []byte
			if e = witness.pool.QueryRow(ctx, `SELECT payload FROM proposed_actions WHERE org=$1 AND run=$2 AND agent='a' AND action=$3 AND state='pending'`, k.OrganizationID, k.ExperimentID, p.ID).Scan(&before); e != nil {
				t.Fatal("recorded pre-dispatch seam", e)
			}
			if revoke {
				receipt, e := s.Accept(ctx, k, policyCommand("revoke", 2, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","gateway_targets":[],"gateway_uses":0}}`))
				if e != nil || receipt.Revision != 3 {
					t.Fatal(receipt, e)
				}
				var revision uint64
				var policy []byte
				if e = witness.pool.QueryRow(ctx, `SELECT e.revision,a.action_policy FROM experiments e JOIN agent_states a ON a.org=e.org AND a.run=e.id WHERE e.org=$1 AND e.id=$2 AND a.agent='a'`, k.OrganizationID, k.ExperimentID).Scan(&revision, &policy); e != nil {
					t.Fatal(e)
				}
				var current core.AgentPolicy
				if e = json.Unmarshal(policy, &current); e != nil {
					t.Fatal(e)
				}
				if revision != 3 || current.GatewayUses != 0 || len(current.GatewayTargets) != 0 {
					t.Fatal("revocation not authoritative", revision, current)
				}
				activities := execution.Activities{Store: s}
				if _, e = activities.ExecutionDispatchScheduled(ctx, a); e == nil {
					t.Fatal("revoked recorded action dispatched")
				}
				// This is the same durable failure disposition AgentActivationScheduled invokes.
				if e = activities.ExecutionBlock(ctx, a); e != nil {
					t.Fatal(e)
				}
			} else {
				if _, e = s.DispatchAction(ctx, a); !errors.Is(e, runtimewire.ErrUnknown) {
					t.Fatal("authorized invocation did not reach target", e)
				}
				if _, e = s.DispatchAction(ctx, a); e != nil {
					t.Fatal(e)
				}
			}
			var after []byte
			var actionState, agentState string
			var uses, effects, attempts, inbox int
			if e = witness.pool.QueryRow(ctx, `SELECT p.payload,p.state,a.status,a.gateway_uses FROM proposed_actions p JOIN agent_states a ON a.org=p.org AND a.run=p.run AND a.agent=p.agent WHERE p.org=$1 AND p.run=$2 AND p.action=$3`, k.OrganizationID, k.ExperimentID, p.ID).Scan(&after, &actionState, &agentState, &uses); e != nil {
				t.Fatal(e)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("immutable recorded intent changed")
			}
			if e = witness.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM effects),(SELECT count(*) FROM gateway_attempts),(SELECT count(*) FROM agent_inbox WHERE agent='b')`).Scan(&effects, &attempts, &inbox); e != nil {
				t.Fatal(e)
			}
			budget, e := witness.Get(ctx, k)
			if e != nil {
				t.Fatal(e)
			}
			if revoke {
				if target.calls != 0 || target.lookups != 0 || actionState != "pending" || agentState != "blocked" || uses != 0 || effects != 0 || attempts != 0 || inbox != 0 || budget.Reserved.Micros != 0 || budget.Used.Micros != 0 {
					t.Fatal("revocation witness", target.calls, target.lookups, actionState, agentState, uses, effects, attempts, inbox, budget)
				}
			} else if target.calls != 1 || target.lookups != 1 || actionState != "delivered" || uses != 1 || effects != 1 || attempts != 1 || inbox != 1 || budget.Reserved.Micros != 0 || budget.Used.Micros != 2 {
				t.Fatal("authorized witness", target.calls, target.lookups, actionState, uses, effects, attempts, inbox, budget)
			}
			t.Logf("revision=%d action=%s agent=%s invoke=%d lookup=%d charged_uses=%d effects=%d gateway_attempts=%d recipient_inputs=%d reserved_micros=%d used_micros=%d", budget.Revision, actionState, agentState, target.calls, target.lookups, uses, effects, attempts, inbox, budget.Reserved.Micros, budget.Used.Micros)
		})
	}
}

func TestGatewayPositiveUseReductionFencesReservedDispatch(t *testing.T) {
	for _, reduce := range []bool{false, true} {
		name := "authorized_control"
		if reduce {
			name = "reduce_two_to_one"
		}
		t.Run(name, func(t *testing.T) {
			s, dsn := database(t)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
			if _, e := s.Create(ctx, k, core.Budget{Micros: 20}); e != nil {
				t.Fatal(e)
			}
			registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
			registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
			if _, e := s.Accept(ctx, k, policyCommand("grant", 1, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","gateway_targets":["model"],"gateway_uses":2}}`)); e != nil {
				t.Fatal(e)
			}
			if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "start", ExpectedRevision: 2, Data: []byte(`{}`)}); e != nil {
				t.Fatal(e)
			}
			a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: "a", Generation: 1, CellID: s.cell, RoutingGeneration: 1}
			a.Seal()
			n, e := s.NextInput(ctx, a)
			if e != nil {
				t.Fatal(e)
			}
			proposals := []program.Action{}
			for i := 0; i < 2; i++ {
				proposals = append(proposals, program.Action{ID: program.ActionID(n.Input.DecisionID, i), Kind: "gateway", Recipient: "b", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(`{}`), Maximum: core.Budget{Micros: 5}}})
			}
			if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: proposals}); e != nil {
				t.Fatal(e)
			}
			target := &gatewayFixture{}
			if e = s.ConfigureGateways(ctx, []runtimewire.GatewayConfig{{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Transport: target, Reconcile: true}}); e != nil {
				t.Fatal(e)
			}
			if _, e = s.DispatchAction(ctx, a); !errors.Is(e, runtimewire.ErrUnknown) {
				t.Fatal(e)
			}
			if _, e = s.DispatchAction(ctx, a); e != nil {
				t.Fatal(e)
			}
			// Exercise the real reservation transaction, pause at its committed boundary.
			if _, _, _, e = s.reserveGateway(ctx, a, proposals[1]); e != nil {
				t.Fatal(e)
			}
			witness, e := Open(ctx, dsn)
			if e != nil {
				t.Fatal(e)
			}
			bindFixtureRecovery(t, witness)
			defer witness.Close()
			var uses int
			var state string
			if e = witness.pool.QueryRow(ctx, `SELECT a.gateway_uses,g.state FROM agent_states a JOIN gateway_attempts g ON g.org=a.org AND g.run=a.run AND g.agent=a.agent WHERE g.action=$1`, proposals[1].ID).Scan(&uses, &state); e != nil || uses != 2 || state != "reserved" {
				t.Fatal("reservation seam", uses, state, e)
			}
			if reduce {
				if _, e = s.Accept(ctx, k, policyCommand("reduce", 2, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","gateway_uses":1}}`)); e != nil {
					t.Fatal(e)
				}
				var cap int
				if e = witness.pool.QueryRow(ctx, `SELECT (action_policy->>'gateway_uses')::int FROM agent_states WHERE agent='a'`).Scan(&cap); e != nil || cap != 1 {
					t.Fatal("reduced positive cap", cap, e)
				}
			}
			_, e = s.DispatchAction(ctx, a)
			if reduce {
				if !errors.Is(e, core.ErrExhausted) {
					t.Fatal("reserved second invocation exceeded reduced current allowance", e, target.calls)
				}
			} else {
				if !errors.Is(e, runtimewire.ErrUnknown) {
					t.Fatal(e)
				}
				if _, e = s.DispatchAction(ctx, a); e != nil {
					t.Fatal(e)
				}
			}
			if e = witness.pool.QueryRow(ctx, `SELECT a.gateway_uses,g.state FROM agent_states a JOIN gateway_attempts g ON g.org=a.org AND g.run=a.run AND g.agent=a.agent WHERE g.action=$1`, proposals[1].ID).Scan(&uses, &state); e != nil {
				t.Fatal(e)
			}
			budget, e := witness.Get(ctx, k)
			if e != nil {
				t.Fatal(e)
			}
			if reduce {
				if target.calls != 1 || target.lookups != 1 || uses != 2 || state != "reserved" || budget.Reserved.Micros != 5 || budget.Used.Micros != 2 {
					t.Fatal(target.calls, target.lookups, uses, state, budget)
				}
			} else if target.calls != 2 || target.lookups != 2 || uses != 2 || state != "result" || budget.Reserved.Micros != 0 || budget.Used.Micros != 4 {
				t.Fatal(target.calls, target.lookups, uses, state, budget)
			}
			t.Logf("reduce=%v invokes=%d lookups=%d cumulative_uses=%d second_attempt=%s reserved=%d used=%d", reduce, target.calls, target.lookups, uses, state, budget.Reserved.Micros, budget.Used.Micros)
		})
	}
}
