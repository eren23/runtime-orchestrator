package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
)

type stagedFixture struct {
	*runtimeProvider
	progresses int
}

func (p *stagedFixture) Progress(ctx context.Context, r runtimewire.Placement, o runtimewire.Object, save func(runtimewire.Object) error) (runtimewire.Object, error) {
	p.progresses++
	if len(o.ProviderState) == 0 {
		o.Pending = true
		o.ProviderState = json.RawMessage(`{"version":1,"phase":"dispatched"}`)
		if e := save(o); e != nil {
			return o, e
		}
		return o, runtimewire.ErrUnknown
	}
	o, e := p.runtimeProvider.Create(ctx, r)
	if e != nil {
		return o, e
	}
	o.ProviderState = json.RawMessage(`{"version":1,"phase":"ready"}`)
	return o, save(o)
}
func (p *stagedFixture) Cleanup(ctx context.Context, r runtimewire.Placement, o runtimewire.Object, save func(runtimewire.Object) error) (runtimewire.Object, error) {
	o.Terminated = true
	o.CleanupComplete = true
	return o, nil
}
func TestStagedProgressAndEstimatedCharge(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	p := &stagedFixture{runtimeProvider: &runtimeProvider{t: t, s: s}}
	cfg := testRuntimeConfig(p.runtimeProvider)
	cfg.Provider = p
	cfg.Pool.SettlementMode = "reserved_maximum_estimate"
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Micros: 20})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)})
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	// The uncertain bootstrap leaves the step open: the read gives no error and no result.
	if _, pr, e := s.RemoteStepProgress(ctx, a, n.Input); e != nil || pr.State == runtimewire.Completed {
		t.Fatal("bootstrap uncertainty lost", pr, e)
	}
	if p.creates != 0 {
		t.Fatal("legacy create bypassed durable staged progress")
	}
	if _, pr, e := runtimeStepToEnd(ctx, s, a, n.Input); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	// The progress path only makes the cleanup due. The cleanup worker runs this pass on the plane.
	if e = s.ReconcileRuntimeCleanup(ctx, k, "a", n.Input.DecisionID); e != nil {
		t.Fatal(e)
	}
	x, _ := s.Get(ctx, k)
	if x.Reserved.Micros != 0 || x.Used.Micros != 10 {
		t.Fatal("estimate must charge entire maximum", x)
	}
	var receipt []byte
	s.pool.QueryRow(ctx, `SELECT cleanup_receipt FROM runtime_attempts`).Scan(&receipt)
	var o runtimewire.Object
	json.Unmarshal(receipt, &o)
	if o.BillingFinal || o.SettlementKind != "reserved_maximum_estimate" || o.Usage.Micros != 10 {
		t.Fatal("misleading settlement", string(receipt))
	}
	if e = s.ReconcileRuntimeCleanup(ctx, k, "a", n.Input.DecisionID); e != nil {
		t.Fatal(e)
	}
	again, _ := s.Get(ctx, k)
	if again.Used != x.Used {
		t.Fatal("double charge")
	}
}
