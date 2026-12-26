package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"sync"
	"testing"
	"time"
)

// Real PostgreSQL witness: two connectors must share a single count/create
// ownership decision, and replacing a connector never refreshes held limits.
func TestModelLedgerCASAndImmutableRunLimits(t *testing.T) {
	s, dsn := database(t)
	q := modelRequest(t, s)
	other, e := Open(context.Background(), dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, other)
	defer other.Close()
	cfg := integration.Admission{ConfigDigest: program.Digest([]byte("config")), Configuration: []byte("config"), Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 500000}, CountAllowance: 10}
	bindModelAdmission(t, s, q, cfg)
	var wg sync.WaitGroup
	wins := make(chan bool, 2)
	errs := make(chan error, 2)
	for _, db := range []*Store{s, other} {
		wg.Add(1)
		go func(db *Store) {
			defer wg.Done()
			_, won, e := db.BeginModel(context.Background(), q, cfg)
			wins <- won
			errs <- e
		}(db)
	}
	wg.Wait()
	close(wins)
	close(errs)
	n := 0
	for win := range wins {
		if win {
			n++
		}
	}
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	if n != 1 {
		t.Fatal("count claim winners", n)
	}
	won, e := s.DispatchModel(context.Background(), q, cfg, 100, 2048, 20980)
	if e != nil || !won {
		t.Fatal(won, e)
	}
	won, e = other.DispatchModel(context.Background(), q, cfg, 100, 2048, 20980)
	if e != nil || won {
		t.Fatal("duplicate create claim", won, e)
	}
	op, e := other.ReadModel(context.Background(), q, cfg.ConfigDigest)
	if e != nil || op.State != "dispatched" || op.ProviderID != "" {
		t.Fatal(op, e)
	}
	changed := q
	changed.Proposal.Arguments = []byte(`{"input":"different"}`)
	if _, _, e = s.BeginModel(context.Background(), changed, cfg); !errors.Is(e, core.ErrConflict) {
		t.Fatal("changed content", e)
	}
	cfg.ConfigDigest = program.Digest([]byte("new pricing"))
	cfg.Configuration = []byte("new pricing")
	if _, e = s.ReadModel(context.Background(), q, cfg.ConfigDigest); !errors.Is(e, core.ErrConflict) {
		t.Fatal("changed pricing", e)
	}
	var held, calls int64
	if e = s.pool.QueryRow(context.Background(), `SELECT held_input,calls FROM model_run_usage`).Scan(&held, &calls); e != nil || held != 100 || calls != 1 {
		t.Fatal(held, calls, e)
	}
}
func modelRequest(t *testing.T, s *Store, scopes ...core.Scope) runtimewire.GatewayRequest {
	t.Helper()
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "model-run"}
	if len(scopes) == 1 {
		k = scopes[0]
	}
	if _, e := s.Create(ctx, k, core.Budget{Tokens: 100000, Micros: 1000000}); e != nil {
		t.Fatal(e)
	}
	a := registerProgress(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "start", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	p := program.Action{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "gateway", Recipient: "b", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(`{"input":"hello"}`), Maximum: core.Budget{Tokens: 10000, Micros: 100000}}}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{p}}); e != nil {
		t.Fatal(e)
	}
	policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", GatewayTargets: []string{"model"}, GatewayUses: 8})
	if _, e = s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1 WHERE agent='a'`, policy); e != nil {
		t.Fatal(e)
	}
	q, _, _, e := s.reserveGateway(ctx, a, p)
	if e != nil {
		t.Fatal(e)
	}
	// Commit the same dispatch seam the gateway worker owns, before handing q to
	// independent connector processes. A short useful deadline is immutable.
	deadline := time.Now().UTC().Add(60 * time.Second)
	q.Deadline = &deadline
	raw, _ := json.Marshal(q)
	if _, e = s.pool.Exec(ctx, `UPDATE gateway_attempts SET state='dispatched',request=$1`, raw); e != nil {
		t.Fatal(e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE effects SET state='dispatched',payload=$1`, raw); e != nil {
		t.Fatal(e)
	}
	return q
}
func TestModelCountAllowancePartitionsAuthorizedMaximum(t *testing.T) {
	for _, allowance := range []int64{10, 100000, 100001} {
		t.Run(fmt.Sprint(allowance), func(t *testing.T) {
			s, _ := database(t)
			q := modelRequest(t, s)
			ctx := context.Background()
			before, err := s.Get(ctx, q.Scope)
			if err != nil {
				t.Fatal(err)
			}
			c := integration.Admission{ConfigDigest: program.Digest([]byte("cfg")), Configuration: []byte("cfg"), Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 500000}, CountAllowance: allowance}
			bindModelAdmission(t, s, q, c)
			_, won, e := s.BeginModel(ctx, q, c)
			if allowance >= q.Proposal.Maximum.Micros {
				if !errors.Is(e, core.ErrExhausted) || won {
					t.Fatal("allowance exceeds authorized exposure", e, won)
				}
				return
			}
			if e != nil || !won {
				t.Fatal(e, won)
			}
			after, err := s.Get(ctx, q.Scope)
			if err != nil {
				t.Fatal(err)
			}
			if before.Reserved != after.Reserved {
				t.Fatal("count enlarged approved exposure", before.Reserved, after.Reserved)
			}
			effect, e := s.GetEffect(ctx, q.Scope, q.Key)
			if e != nil || effect.Request.Maximum.Micros != q.Proposal.Maximum.Micros-allowance {
				t.Fatal("split maximum", effect, e)
			}
			if _, e = s.DispatchModel(ctx, q, c, 100, 2048, q.Proposal.Maximum.Micros); !errors.Is(e, core.ErrExhausted) {
				t.Fatal("generation used count share", e)
			}
		})
	}
}
func TestModelSharedLimitsAcrossParticipantsAndTargets(t *testing.T) {
	for _, dimension := range []string{"calls", "input", "output", "money", "configuration"} {
		t.Run(dimension, func(t *testing.T) {
			s, _ := database(t)
			q := modelRequest(t, s)
			ctx := context.Background()
			c := integration.Admission{ConfigDigest: program.Digest([]byte("config")), Configuration: []byte("config"), Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 500000}, CountAllowance: 10}
			if dimension == "calls" {
				c.Limits.Calls = 1
			}
			if dimension == "input" {
				c.Limits.Input = 150
			}
			if dimension == "output" {
				c.Limits.Output = 3000
			}
			if dimension == "money" {
				c.Limits.Micros = 30000
			}
			bindModelAdmission(t, s, q, c)
			if _, won, e := s.BeginModel(ctx, q, c); e != nil || !won {
				t.Fatal(won, e)
			}
			if won, e := s.DispatchModel(ctx, q, c, 100, 2048, 20980); e != nil || !won {
				t.Fatal(won, e)
			}
			// Another logical participant/finalizer targets a different configured model.
			// The same run row must account for both, including first operation uncertainty.
			second := modelSecondRequest(t, s, q)
			c.ConfigDigest = program.Digest([]byte("other-target-pricing"))
			c.Configuration = []byte("other-target-pricing")
			if dimension == "configuration" {
				c.Limits.Input++
			}
			bindModelAdmission(t, s, second, c)
			_, won, e := s.BeginModel(ctx, second, c)
			if dimension == "calls" || dimension == "configuration" {
				if e == nil || won {
					t.Fatal("target reset shared limits", e, won)
				}
				return
			}
			if e != nil || !won {
				t.Fatal(e, won)
			}
			if won, e = s.DispatchModel(ctx, second, c, 100, 2048, 20980); !errors.Is(e, core.ErrExhausted) || won {
				t.Fatal("shared cap exceeded", dimension, e, won)
			}
			var rows int
			if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM model_run_usage`).Scan(&rows); e != nil || rows != 1 {
				t.Fatal(rows, e)
			}
		})
	}
}
func modelSecondRequest(t *testing.T, s *Store, first runtimewire.GatewayRequest) runtimewire.GatewayRequest {
	t.Helper()
	ctx := context.Background()
	k := first.Scope
	a := registerProgress(t, s, k, "finalizer", program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, e := s.AppendEvent(ctx, k, "finalizer", execution.Submission{Version: 1, EventID: "finalize", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	p := program.Action{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "gateway", Recipient: "b", Gateway: &program.Gateway{Target: "other-model", Revision: "r2", Arguments: []byte(`{"input":"finalize"}`), Maximum: core.Budget{Tokens: 10000, Micros: 100000}}}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{p}}); e != nil {
		t.Fatal(e)
	}
	policy, _ := json.Marshal(core.AgentPolicy{Role: "worker", GatewayTargets: []string{"other-model"}, GatewayUses: 8})
	if _, e = s.pool.Exec(ctx, `UPDATE agent_states SET action_policy=$1 WHERE agent='finalizer'`, policy); e != nil {
		t.Fatal(e)
	}
	q, _, _, e := s.reserveGateway(ctx, a, p)
	if e != nil {
		t.Fatal(e)
	}
	raw, _ := json.Marshal(q)
	if _, e = s.pool.Exec(ctx, `UPDATE gateway_attempts SET state='dispatched' WHERE agent='finalizer'`); e != nil {
		t.Fatal(e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE effects SET state='dispatched',payload=$1 WHERE operation=$2`, raw, q.Key); e != nil {
		t.Fatal(e)
	}
	return q
}
func TestModelFirstUseRejectsStaleCatalogBinding(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	ctx := context.Background()
	c := integration.Admission{ConfigDigest: program.Digest([]byte("correct")), Configuration: []byte("correct"), Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 500000}, CountAllowance: 10}
	bindModelAdmission(t, s, q, c)
	c.ConfigDigest = program.Digest([]byte("stale-pricing-or-model"))
	c.Configuration = []byte("stale-pricing-or-model")
	if _, won, e := s.BeginModel(ctx, q, c); !errors.Is(e, core.ErrConflict) || won {
		t.Fatal("unbound first dispatch", won, e)
	}
	var count int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM model_operations`).Scan(&count); e != nil {
		t.Fatal(e)
	}
	if count != 0 {
		t.Fatal(count)
	}
}
func bindModelAdmission(t *testing.T, s *Store, q runtimewire.GatewayRequest, c integration.Admission) {
	t.Helper()
	cfg := runtimewire.GatewayConfig{ID: q.Proposal.Target, Revision: q.Proposal.Revision, Organizations: []string{q.Scope.OrganizationID}, Maximum: q.Proposal.Maximum, Reconcile: true, ProgressVersion: 1, DeadlineSeconds: 60, ConfigurationDigest: c.ConfigDigest, Transport: progressTransportStub{}}
	if e := s.ConfigureGateways(context.Background(), []runtimewire.GatewayConfig{cfg}); e != nil {
		t.Fatal(e)
	}
}
