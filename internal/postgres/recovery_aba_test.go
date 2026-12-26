package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"strings"
	"testing"
	"time"
)

type recoveryABALedger struct {
	*Store
	t         *testing.T
	calls, at int
}

func (l *recoveryABALedger) FreshModelAuthority(ctx context.Context, q runtimewire.GatewayRequest, generation uint64) error {
	l.calls++
	if l.calls == l.at {
		holdClearForABA(l.t, l.Store, ctx)
	}
	return l.Store.FreshModelAuthority(ctx, q, generation)
}
func holdClearForABA(t *testing.T, s *Store, ctx context.Context) {
	t.Helper()
	proof := recoveryProof("aba-clear", "fence", core.Scope{}, "", "", program.Digest([]byte("fixture external fence")))
	proof.Generation = 2
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e := s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	if _, e := s.ChangeRecovery(ctx, "fixture", recovery.Command{OperationID: "aba-hold", IdempotencyKey: "aba-hold", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "hold", Reason: "independent fixture fence"}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.ChangeRecovery(ctx, "fixture", recovery.Command{OperationID: "aba-clear", IdempotencyKey: "aba-clear", ExpectedEpoch: 1, ExpectedGeneration: 2, Action: "clear", Reason: "fixture fences complete", EvidenceReference: proof.Reference}); e != nil {
		t.Fatal(e)
	}
}

// Fault: hold and clear recovery after the real count/dispatch CAS commits.
// Witness: authority generation, SQL operation state and adapter request record.
// Verdict: the old winner sends no new provider operation, while a fresh
// generation still works. OpenRouter's count is local, so neither seam sends HTTP.
func TestRecoveryHoldClearDoesNotReviveModelCASWinner(t *testing.T) {
	eachModelAdapter(t, func(t *testing.T, m *modelScenario) {
		for _, point := range []int{1, 2} {
			t.Run(map[int]string{1: "count", 2: "new"}[point], func(t *testing.T) {
				m := &modelScenario{openrouter: m.openrouter, fixture: &modelWitness{}, wire: &routerHTTP{}}
				s, _ := database(t)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				q := modelRequest(t, s)
				ledger := &recoveryABALedger{Store: s, t: t, at: point}
				adapter := m.adapter(t, s, ledger)
				if _, e := adapter.InvokeProgress(ctx, q); !errors.Is(e, core.ErrDenied) {
					t.Fatalf("old CAS winner was not fenced: %v", e)
				}
				var operations []string
				if point == 2 {
					operations = append(operations, "count")
				}
				if ledger.calls != point || m.seen() != m.want(operations...) {
					t.Fatalf("old CAS revived after hold-clear: seam=%d wire=%s", ledger.calls, m.seen())
				}
				w := routerWitness(t, s)
				wantState := map[int]string{1: "counting", 2: "dispatched"}[point]
				if w.State != wantState || w.ProviderID != "" || w.Used != 0 {
					t.Fatalf("CAS witness: %+v", w)
				}
				state, e := s.RecoveryState(ctx)
				if e != nil || state.Held || state.Generation != 3 {
					t.Fatalf("hold-clear witness %+v %v", state, e)
				}
				fresh := modelRequest(t, s, core.Scope{OrganizationID: "org", ExperimentID: "fresh-generation"})
				if _, e = adapter.InvokeProgress(ctx, fresh); e != nil {
					t.Fatalf("current generation positive control: %v", e)
				}
				operations = append(operations, "count", "create")
				if m.seen() != m.want(operations...) {
					t.Fatalf("new admission did not Count/New exactly once: %s", m.seen())
				}
			})
		}
	})
}

type recoveryTraceKey struct{}
type recoveryCommitPause struct {
	armed, fired bool
	pause        func()
}

func (p *recoveryCommitPause) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	transition := strings.Contains(d.SQL, "UPDATE runtime_attempts SET state=$6") && len(d.Args) > 5 && d.Args[5] == "creating"
	return context.WithValue(ctx, recoveryTraceKey{}, []bool{transition, strings.EqualFold(d.SQL, "commit")})
}
func (p *recoveryCommitPause) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	flags, _ := ctx.Value(recoveryTraceKey{}).([]bool)
	if len(flags) != 2 || d.Err != nil {
		return
	}
	if flags[0] {
		p.armed = true
	}
	if flags[1] && p.armed && !p.fired {
		p.fired = true
		p.pause()
	}
}

// Pause after the real creating CAS COMMIT but before returning to provider I/O.
// A second activated Store changes authority while no transaction lock is held.
func TestRecoveryHoldClearDoesNotReviveRuntimeCASWinner(t *testing.T) {
	s, url := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	control, e := Open(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	defer control.Close()
	bindFixtureRecovery(t, control)
	provider := &runtimeProvider{t: t, s: s, live: true}
	cfg := testRuntimeConfig(provider)
	if e = s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	act, in := recoveryProgressInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "runtime-aba"}, "a", cfg)
	tracer := &recoveryCommitPause{pause: func() { holdClearForABA(t, control, ctx) }}
	pc := s.pool.Config()
	pc.ConnConfig.Tracer = tracer
	traced, e := pgxpool.NewWithConfig(ctx, pc)
	if e != nil {
		t.Fatal(e)
	}
	defer traced.Close()
	original := s.pool
	s.pool = traced
	defer func() { s.pool = original }()
	if _, _, e = s.RemoteStepProgress(ctx, act, in); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("old winner: %v", e)
	}
	if !tracer.fired || provider.creates != 0 || provider.launch.calls != 0 {
		t.Fatalf("CAS/wire witness fired=%v create=%d execute=%d", tracer.fired, provider.creates, provider.launch.calls)
	}
	if _, e = s.NextInput(ctx, act); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("old grant revived: %v", e)
	}
	freshAct, fresh := recoveryProgressInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "runtime-fresh"}, "a", cfg)
	if _, pr, e := runtimeStepToEnd(ctx, s, freshAct, fresh); e != nil || pr.State != runtimewire.Completed {
		t.Fatalf("fresh generation: %v %v", pr, e)
	}
	if provider.creates != 1 || provider.launch.calls != 1 {
		t.Fatalf("fresh control create=%d execute=%d", provider.creates, provider.launch.calls)
	}
}
func TestRecoveryHoldClearDoesNotRenewReservedEffect(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "org", ExperimentID: "effect-aba"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 20}); e != nil {
		t.Fatal(e)
	}
	q := core.EffectRequest{OperationID: "before", ExpectedRevision: 1, Maximum: core.Budget{Micros: 5}}
	if _, e := s.Reserve(ctx, k, q); e != nil {
		t.Fatal(e)
	}
	holdClearForABA(t, s, ctx)
	if e := s.Dispatch(ctx, k, "before", 1); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("old reservation renewed: %v", e)
	}
	q.OperationID = "after"
	if _, e := s.Reserve(ctx, k, q); e != nil {
		t.Fatal(e)
	}
	if e := s.Dispatch(ctx, k, "after", 1); e != nil {
		t.Fatal(e)
	}
}

func TestRecoveryHoldClearDoesNotReviveLocalAction(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "org", ExperimentID: "local-aba"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	for _, agent := range []string{"a", "b"} {
		registerScript(t, s, k, agent, program.Script{Version: "scripted/v1", CopyEvent: true})
	}
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "one", Kind: "input", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	a := activationFor(k, "a", 1)
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	action := program.Action{ID: program.ActionID(n.Input.DecisionID, 0), Kind: "message", Recipient: "b", Message: []byte(`{}`)}
	if _, e = s.RecordDecision(ctx, n.Input, program.Output{State: []byte(`{}`), Actions: []program.Action{action}}); e != nil {
		t.Fatal(e)
	}
	holdClearForABA(t, s, ctx)
	if _, e = s.DispatchAction(ctx, a); !errors.Is(e, core.ErrDenied) {
		t.Fatalf("old local action resumed: %v", e)
	}
	var nrows int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE org=$1 AND run=$2 AND agent='b'`, k.OrganizationID, k.ExperimentID).Scan(&nrows); e != nil || nrows != 0 {
		t.Fatalf("recipient witness %d %v", nrows, e)
	}
}

func TestRecoveryMissingOrStaleGrantNeverInheritsAuthority(t *testing.T) {
	for _, mode := range []string{"missing", "stale-with-newer-program"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := database(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			p := &runtimeProvider{t: t, s: s, live: true}
			cfg := testRuntimeConfig(p)
			if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
				t.Fatal(e)
			}
			act, in := recoveryProgressInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "grant-boundary"}, "a", cfg)
			if mode == "missing" {
				if _, e := s.pool.Exec(ctx, `DELETE FROM recovery_admissions WHERE org=$1 AND run=$2`, in.Scope.OrganizationID, in.Scope.ExperimentID); e != nil {
					t.Fatal(e)
				}
			} else {
				holdClearForABA(t, s, ctx)
				// Inject a newer independent program fact alongside the old grant. It must
				// never supersede the original grant's explicit stale-generation denial.
				if _, e := s.pool.Exec(ctx, `INSERT INTO recovery_admissions(org,run,kind,agent,identity,generation) VALUES($1,$2,'program','a','a',3)`, in.Scope.OrganizationID, in.Scope.ExperimentID); e != nil {
					t.Fatal(e)
				}
			}
			if _, _, e := s.RemoteStepProgress(ctx, act, in); !errors.Is(e, core.ErrDenied) {
				t.Fatalf("%s admitted runtime: %v", mode, e)
			}
			if _, e := s.NextInput(ctx, act); !errors.Is(e, core.ErrDenied) {
				t.Fatalf("%s admitted old grant: %v", mode, e)
			}
			if p.creates != 0 || p.launch.calls != 0 {
				t.Fatal("provider mutation", p.creates, p.launch.calls)
			}
			var n int
			if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE org=$1 AND run=$2`, in.Scope.OrganizationID, in.Scope.ExperimentID).Scan(&n); e != nil || n != 0 {
				t.Fatal("new runtime ownership", n, e)
			}
		})
	}
}

// recoveryProgressInput is physicalInput on progress version 1: it registers the OCI agent with progress version 1
// and returns the sealed activation (SchedulingVersion 1, ProgressVersion 1) with its first input.
func recoveryProgressInput(t *testing.T, s *Store, k core.Scope, agent string, cfg runtimewire.PoolConfig) (execution.Activation, program.Input) {
	t.Helper()
	ctx := context.Background()
	if _, e := s.Create(ctx, k, core.Budget{Micros: 1000}); e != nil && !errors.Is(e, core.ErrConflict) {
		t.Fatal(e)
	}
	a := registerProgress(t, s, k, agent, program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}})
	if _, e := s.AppendEvent(ctx, k, agent, execution.Submission{Version: 1, EventID: "input", ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	return a, n.Input
}
