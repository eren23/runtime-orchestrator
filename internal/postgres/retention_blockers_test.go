package postgres

import (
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

func TestRetentionUncertainPublicationCannotCloseOrAgeOut(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	now := time.Now().UTC()
	s.retentionClock = func() time.Time { return now }
	k := core.Scope{OrganizationID: "pending", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	a := artifactSetup(t, s, k, "a")
	if _, e := s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	// A publication row of the removed S3 store with an unknown PUT outcome. No code writes one now.
	if _, e := s.pool.Exec(ctx, `INSERT INTO artifact_publications(org,run,agent,action,object_key,digest,size,content,activation,proposal_digest,state,dispatched) SELECT org,run,agent,action,'legacy-key','digest',13,convert_to('{"answer":42}','UTF8'),'{}','digest','dispatched',true FROM proposed_actions WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	fenceRetention(t, s, k)
	finishRetentionAgent(t, s, a)
	if _, e := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); !errors.Is(e, core.ErrDenied) {
		t.Fatal(e)
	}
	now = now.Add(100 * 24 * time.Hour)
	if e := s.DrainRetention(ctx); e != nil {
		t.Fatal(e)
	}
	var held bool
	var size int
	var state string
	if e := s.pool.QueryRow(ctx, `SELECT held,octet_length(content),state FROM artifact_publications`).Scan(&held, &size, &state); e != nil || !held || size != 13 || state != "dispatched" {
		t.Fatal(held, size, state, e)
	}
	// The removed S3 store settled such a row. Settle it by hand.
	if _, e := s.pool.Exec(ctx, `UPDATE artifact_publications SET state='cleaned',held=false`); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, k, "closed")
}
func TestRetentionUncertainGatewayBlocksThenReconciles(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	now := time.Now().UTC()
	s.retentionClock = func() time.Time { return now }
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 20}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	p := program.Action{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "gateway", Recipient: "b", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(`{"q":"hello"}`), Maximum: core.Budget{Micros: 5}}}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{p}}); e != nil {
		t.Fatal(e)
	}
	g := &gatewayFixture{}
	if e = s.ConfigureGateways(ctx, []runtimewire.GatewayConfig{{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, Transport: g, Reconcile: true}}); e != nil {
		t.Fatal(e)
	}
	policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", GatewayTargets: []string{"model"}, GatewayUses: 1})
	if _, e = s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1 WHERE agent='a'`, policy); e != nil {
		t.Fatal(e)
	}
	if _, e = s.DispatchAction(ctx, a); e == nil {
		t.Fatal("unknown gateway claimed success")
	}
	fenceRetention(t, s, k)
	finishRetentionAgent(t, s, a)
	if _, e = s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); !errors.Is(e, core.ErrDenied) {
		t.Fatal(e)
	}
	now = now.Add(100 * 24 * time.Hour)
	if e = s.DrainRetention(ctx); e != nil {
		t.Fatal(e)
	}
	x, e := s.Get(ctx, k)
	if e != nil || x.Reserved.Micros != 5 || g.calls != 1 {
		t.Fatal(x, g.calls, e)
	}
	if _, e = s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, k, "closed")
	x, e = s.Get(ctx, k)
	if e != nil || x.Reserved.Micros != 0 || x.Used.Micros != 2 || g.calls != 1 || g.lookups != 1 {
		t.Fatal(x, g.calls, g.lookups, e)
	}
	if _, e = s.dispatchGateway(ctx, a, p); e == nil {
		t.Fatal("closed gateway admitted")
	}
	if g.calls != 1 || g.lookups != 1 {
		t.Fatal(g.calls, g.lookups)
	}
}
