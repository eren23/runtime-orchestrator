package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
	"time"
)

func TestRecoveryHoldStopsStagedProvisionAndExistingGrant(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := &stagedFixture{runtimeProvider: &runtimeProvider{t: t, s: s, live: true}}
	cfg := testRuntimeConfig(p.runtimeProvider)
	cfg.Provider = p
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "staged-hold"}
	act, in := recoveryProgressInput(t, s, k, "a", cfg)
	// The staged bootstrap leaves the step open: the read gives no error and no result.
	if _, pr, e := s.RemoteStepProgress(ctx, act, in); e != nil || pr.State == runtimewire.Completed || p.progresses != 1 || p.creates != 0 {
		t.Fatalf("staged positive control: %d %d %v %v", p.progresses, p.creates, pr, e)
	}
	if _, e := s.pool.Exec(ctx, `UPDATE recovery_authority SET held=true WHERE singleton`); e != nil {
		t.Fatal(e)
	}
	if _, _, e := s.RemoteStepProgress(ctx, act, in); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("staged resumed under hold: %v", e)
	}
	if p.progresses != 1 || p.creates != 0 || p.launch.calls != 0 {
		t.Fatal("held staged provider mutated", p.progresses, p.creates, p.launch.calls)
	}
	if _, e := s.NextInput(ctx, act); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("old grant bypassed hold: %v", e)
	}
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "late", Kind: "input", ExpectedRevision: 1, Data: []byte(`{}`)}); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("held event admission: %v", e)
	}
	if _, e := s.RegisterAgent(ctx, k, execution.Registration{Version: 1, OperationID: "late", IdempotencyKey: "late", ExpectedRevision: 1, AgentID: "late", InitialState: []byte(`{}`), Program: program.Script{Version: "scripted/v1", CopyEvent: true}}); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("held registration: %v", e)
	}
}

type recoveryHoldOnInspect struct{ *runtimeProvider }

func (p *recoveryHoldOnInspect) Inspect(ctx context.Context, r runtimewire.Placement) (runtimewire.Object, error) {
	if _, e := p.s.pool.Exec(ctx, `UPDATE recovery_authority SET held=true WHERE singleton`); e != nil {
		return runtimewire.Object{}, e
	}
	return p.runtimeProvider.Inspect(ctx, r)
}
func TestRecoveryHoldBetweenCreateAndFirstExecute(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	p := &recoveryHoldOnInspect{&runtimeProvider{t: t, s: s, live: true}}
	cfg := testRuntimeConfig(p.runtimeProvider)
	cfg.Provider = p
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	act, in := recoveryProgressInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "first-execute"}, "a", cfg)
	if _, _, e := s.RemoteStepProgress(ctx, act, in); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("first Execute admitted after hold: %v", e)
	}
	if p.creates != 1 || p.launch.calls != 0 {
		t.Fatalf("independent provider/runner witness %d/%d", p.creates, p.launch.calls)
	}
	var state string
	if e := s.pool.QueryRow(ctx, `SELECT state FROM runtime_attempts WHERE attempt=$1`, p.obj.Binding.Attempt).Scan(&state); e != nil || state != "ready" {
		t.Fatal(state, e)
	}
}

// recoveryHoldBeforeDispatch pauses after preflight, before the real dispatch
// CAS. It works for a remote count and OpenRouter's local byte-bound calculation.
type recoveryHoldBeforeDispatch struct {
	*Store
	hold func()
}

func (l recoveryHoldBeforeDispatch) DispatchModel(ctx context.Context, q runtimewire.GatewayRequest, c integration.Admission, input, output, micros int64) (bool, error) {
	l.hold()
	return l.Store.DispatchModel(ctx, q, c, input, output, micros)
}

// Fault: recovery is held before admission or between preflight and dispatch.
// Witness: adapter requests and SQL budget. Verdict: no paid create is sent and
// the original uncertainty stays reserved; OpenRouter sends no remote count.
func TestRecoveryHoldFencesModelCountAndPaidCreate(t *testing.T) {
	eachModelAdapter(t, func(t *testing.T, m *modelScenario) {
		for _, point := range []string{"before-count", "after-count"} {
			t.Run(point, func(t *testing.T) {
				m := &modelScenario{openrouter: m.openrouter, fixture: &modelWitness{}, wire: &routerHTTP{}}
				s, _ := database(t)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				q := modelRequest(t, s)
				held := false
				hold := func() {
					if _, e := s.pool.Exec(ctx, `UPDATE recovery_authority SET held=true WHERE singleton`); e != nil {
						t.Error(e)
					}
					held = true
				}
				ledger := integration.Ledger(s)
				if point == "after-count" {
					ledger = recoveryHoldBeforeDispatch{Store: s, hold: hold}
				}
				adapter := m.adapter(t, s, ledger)
				if point == "before-count" {
					hold()
				}
				p, err := adapter.InvokeProgress(ctx, q)
				if err != nil && !errors.Is(err, core.ErrDenied) {
					t.Fatal("unexpected hold failure", err)
				}
				if err == nil && (p.Progress.State != runtimewire.Completed || p.Result.Usage != (core.Budget{})) {
					t.Fatal("held preflight was not rejected without usage", p)
				}
				var operations []string
				if point == "after-count" {
					operations = append(operations, "count")
				}
				if !held || m.seen() != m.want(operations...) {
					t.Fatalf("hold/provider witness held=%v wire=%s", held, m.seen())
				}
				x, e := s.Get(ctx, q.Scope)
				if e != nil || x.Reserved.Micros == 0 {
					t.Fatal("uncertain liability released", x, e)
				}
				if x.Reserved.Micros != q.Proposal.Maximum.Micros || x.Used != (core.Budget{}) {
					t.Fatal("held operation changed liability or fabricated usage", x)
				}
			})
		}
	})
}
