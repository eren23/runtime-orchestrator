package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
)

// Scenarios use isolated real PostgreSQL schemas, independent SQL witnesses,
// 30s deadlines and fixture cleanup. database skips explicitly without the test
// URL. Wire tests prove local protocol behavior, not a live provider.
// The witness of the slots reads the new schema and the schema before it.
func slotContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}
func slotWitness(t *testing.T, ctx context.Context, dsn string) *pgx.Conn {
	t.Helper()
	w, e := pgx.Connect(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = w.Close(c)
	})
	return w
}
func slotHeld(t *testing.T, ctx context.Context, w *pgx.Conn, id string) bool {
	t.Helper()
	var modern, held bool
	if e := w.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='runtime_attempts' AND column_name='released')`).Scan(&modern); e != nil {
		t.Fatal(e)
	}
	q := `SELECT held FROM physical_allocations WHERE attempt=$1`
	if modern {
		q = `SELECT NOT released FROM runtime_attempts WHERE attempt=$1`
	}
	if e := w.QueryRow(ctx, q, id).Scan(&held); e != nil {
		t.Fatal(e)
	}
	return held
}
func slotNoLoser(t *testing.T, ctx context.Context, w *pgx.Conn, in program.Input) {
	t.Helper()
	id := program.Digest([]byte(in.Scope.OrganizationID + "\x00" + in.Scope.ExperimentID + "\x00" + in.AgentID + "\x00" + in.DecisionID))
	var attempts, effects int
	var tokens, micros, sumTokens, sumMicros int64
	if e := w.QueryRow(ctx, `SELECT (SELECT count(*) FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3),(SELECT count(*) FROM effects WHERE org=$1 AND run=$2 AND operation=$4),reserved_tokens,reserved_micros,(SELECT COALESCE(sum(maximum_tokens),0) FROM effects WHERE org=$1 AND run=$2),(SELECT COALESCE(sum(maximum_micros),0) FROM effects WHERE org=$1 AND run=$2) FROM experiments WHERE org=$1 AND id=$2`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, id).Scan(&attempts, &effects, &tokens, &micros, &sumTokens, &sumMicros); e != nil {
		t.Fatal(e)
	}
	if attempts != 0 || effects != 0 || tokens != sumTokens || micros != sumMicros {
		t.Fatal("loser acquired attempt, effect or reservation", attempts, effects, tokens, micros)
	}
}
func slotConfigure(t *testing.T, ctx context.Context, s *Store, limit int, cfgs ...runtimewire.PoolConfig) {
	t.Helper()
	l := capacity.SmokePhysicalLimits()
	l.GlobalActive = limit
	if e := s.ConfigurePhysicalLimits(ctx, l); e != nil {
		t.Fatal(e)
	}
	if e := s.ConfigureRuntime(ctx, cfgs, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
}

// Sequential admissions eliminate the race that could hide the old run bound.
func TestRunDimensionIsGone(t *testing.T) {
	s, dsn := database(t)
	ctx := slotContext(t)
	l := capacity.SmokePhysicalLimits()
	l.GlobalActive, l.RunActive = 2, 1
	if e := s.ConfigurePhysicalLimits(ctx, l); e != nil {
		t.Fatal(e)
	}
	cfg := testRuntimeConfig(&runtimeProvider{})
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	for _, agent := range []string{"a", "b"} {
		in := physicalInput(t, s, k, agent, cfg)
		if _, e := s.admitRuntime(ctx, in, cfg); e != nil {
			t.Fatalf("agent %s: %v", agent, e)
		}
	}
	in := physicalInput(t, s, k, "c", cfg)
	if _, e := s.admitRuntime(ctx, in, cfg); !errors.Is(e, capacity.ErrBusy) {
		t.Fatal("third admission", e)
	}
	slotNoLoser(t, ctx, slotWitness(t, ctx, dsn), in)
}
func TestLastSlotAcrossReplicas(t *testing.T) {
	s, dsn := database(t)
	ctx := slotContext(t)
	a := testRuntimeConfig(&runtimeProvider{})
	b := a
	b.Pool.ID, b.Organizations = "other-pool", []string{"other"}
	slotConfigure(t, ctx, s, 1, a, b)
	peer, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer peer.Close()
	bindFixtureRecovery(t, peer)
	if e = peer.ConfigureRuntime(ctx, []runtimewire.PoolConfig{a, b}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	inputs := []program.Input{physicalInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "one"}, "a", a), physicalInput(t, s, core.Scope{OrganizationID: "other", ExperimentID: "two"}, "a", b)}
	configs := []runtimewire.PoolConfig{a, b}
	stores := []*Store{s, peer}
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, 2)
	rows := make([]runtimeAttempt, 2)
	for i := range inputs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			select {
			case <-start:
			case <-ctx.Done():
				errs[i] = ctx.Err()
				return
			}
			rows[i], errs[i] = stores[i].admitRuntime(ctx, inputs[i], configs[i])
		}(i)
	}
	close(start)
	wg.Wait()
	w := slotWitness(t, ctx, dsn)
	wins, held := 0, 0
	for i, e := range errs {
		if e == nil {
			wins++
			if slotHeld(t, ctx, w, rows[i].Attempt) {
				held++
			}
			replay, e := stores[1-i].admitRuntime(ctx, inputs[i], configs[i])
			if e != nil || replay.Attempt != rows[i].Attempt || !bytes.Equal(replay.Placement, rows[i].Placement) {
				t.Fatal("replay changed", e)
			}
		} else if errors.Is(e, capacity.ErrBusy) {
			slotNoLoser(t, ctx, w, inputs[i])
		} else {
			t.Fatal(e)
		}
	}
	var count int
	if e = w.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts`).Scan(&count); e != nil {
		t.Fatal(e)
	}
	if wins != 1 || held != 1 || count != 1 {
		t.Fatal("plane limit", wins, held, count)
	}
}

// A retry racing the original admission must reuse its slot even at P=1.
// Eight callers share one decision across two stores. An independent SQL
// connection witnesses one held attempt within the fixture's 30s deadline.
func TestConcurrentOriginalAdmissionRetry(t *testing.T) {
	s, dsn := database(t)
	ctx := slotContext(t)
	cfg := testRuntimeConfig(&runtimeProvider{})
	slotConfigure(t, ctx, s, 1, cfg)
	peer, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer peer.Close()
	bindFixtureRecovery(t, peer)
	if e = peer.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	in := physicalInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "retry"}, "a", cfg)
	stores := []*Store{s, peer}
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, 8)
	for i := range errs {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			select {
			case <-start:
			case <-ctx.Done():
				errs[i] = ctx.Err()
				return
			}
			_, errs[i] = stores[i/4].admitRuntime(ctx, in, cfg)
		}(i)
	}
	close(start)
	wg.Wait()
	for i, e := range errs {
		if e != nil {
			t.Errorf("caller %d: %v", i, e)
		}
	}
	var held int
	if e = slotWitness(t, ctx, dsn).QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE NOT released`).Scan(&held); e != nil {
		t.Fatal(e)
	}
	if held != 1 {
		t.Fatalf("held attempts: got %d, want 1", held)
	}
}

func TestAdmissionRefusesOtherIsolation(t *testing.T) {
	s, dsn := database(t)
	ctx := slotContext(t)
	cfg := testRuntimeConfig(&runtimeProvider{})
	slotConfigure(t, ctx, s, 2, cfg)
	in := physicalInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "repeatable"}, "a", cfg)
	u, e := url.Parse(dsn)
	if e != nil {
		t.Fatal(e)
	}
	q := u.Query()
	q.Set("default_transaction_isolation", "repeatable read")
	u.RawQuery = strings.ReplaceAll(q.Encode(), "+", "%20") // pgx keeps a plus sign in a query value.
	peer, e := Open(ctx, u.String())
	if e != nil {
		t.Fatal(e)
	}
	defer peer.Close()
	bindFixtureRecovery(t, peer)
	if e = peer.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	if _, e = peer.admitRuntime(ctx, in, cfg); !errors.Is(e, core.ErrDenied) {
		t.Fatal("unsupported isolation admitted", e)
	}
	slotNoLoser(t, ctx, slotWitness(t, ctx, dsn), in)
	if _, e = s.admitRuntime(ctx, in, cfg); e != nil {
		t.Fatal("read committed control", e)
	}
}
func TestPlaneLimitConflictAcrossReplicas(t *testing.T) {
	for _, defaults := range []bool{false, true} {
		t.Run(map[bool]string{false: "explicit", true: "default-first"}[defaults], func(t *testing.T) {
			s, dsn := database(t)
			ctx := slotContext(t)
			cfg := testRuntimeConfig(&runtimeProvider{})
			l := capacity.SmokePhysicalLimits()
			l.GlobalActive = 6
			if defaults {
				if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
					t.Fatal(e)
				}
			} else if e := s.ConfigurePhysicalLimits(ctx, l); e != nil {
				t.Fatal(e)
			}
			peer, e := Open(ctx, dsn)
			if e != nil {
				t.Fatal(e)
			}
			defer peer.Close()
			other := capacity.SmokePhysicalLimits()
			if defaults {
				other = l
			}
			if e = peer.ConfigurePhysicalLimits(ctx, other); !errors.Is(e, core.ErrConflict) {
				t.Fatal("conflicting limits accepted", e)
			}
			want := l
			if defaults {
				want = capacity.SmokePhysicalLimits()
			}
			if e = peer.ConfigurePhysicalLimits(ctx, want); e != nil {
				t.Fatal("equal bytes refused", e)
			}
			var raw []byte
			var got capacity.PhysicalLimits
			if e = slotWitness(t, ctx, dsn).QueryRow(ctx, `SELECT configuration FROM physical_configuration WHERE singleton`).Scan(&raw); e != nil {
				t.Fatal(e)
			}
			if json.Unmarshal(raw, &got) != nil || got != want {
				t.Fatal("configuration changed", string(raw))
			}
		})
	}
}

type slotBooleanProvider struct{ *runtimeProvider }

func (p *slotBooleanProvider) Progress(context.Context, runtimewire.Placement, runtimewire.Object, func(runtimewire.Object) error) (runtimewire.Object, error) {
	return runtimewire.Object{}, core.ErrDenied
}
func (p *slotBooleanProvider) Cleanup(_ context.Context, _ runtimewire.Placement, o runtimewire.Object, _ func(runtimewire.Object) error) (runtimewire.Object, error) {
	o.Terminated, o.CleanupComplete, o.BillingFinal = true, true, true
	return o, nil
}

type slotWrongIdentityProvider struct{ *slotBooleanProvider }

func (p *slotWrongIdentityProvider) ExactTermination(runtimewire.Placement, runtimewire.Object) bool {
	return true
}
func (p *slotWrongIdentityProvider) Cleanup(ctx context.Context, r runtimewire.Placement, o runtimewire.Object, save func(runtimewire.Object) error) (runtimewire.Object, error) {
	o, e := p.slotBooleanProvider.Cleanup(ctx, r, o, save)
	o.ExecutionIdentity = "different-container"
	return o, e
}

// Clear non-runtime obligations only; never rewrite effect/reservation/attempt
// evidence to manufacture eligibility. All changes are isolated test setup.
func slotClose(t *testing.T, ctx context.Context, s *Store, k core.Scope) error {
	t.Helper()
	x, e := s.Get(ctx, k)
	if e != nil {
		t.Fatal(e)
	}
	if !x.Fenced {
		fenceRetention(t, s, k)
	}
	for _, q := range []string{`DELETE FROM agent_wakeups WHERE org=$1 AND run=$2`, `UPDATE agent_activations SET state='closed' WHERE org=$1 AND run=$2`, `UPDATE agent_states SET active_generation=NULL,status='finished' WHERE org=$1 AND run=$2`} {
		if _, e = s.pool.Exec(ctx, q, k.OrganizationID, k.ExperimentID); e != nil {
			t.Fatal(e)
		}
	}
	x, e = s.Get(ctx, k)
	if e != nil {
		t.Fatal(e)
	}
	_, e = s.Accept(ctx, k, retentionCommand("close_for_retention", x.Revision))
	return e
}
func slotKubernetes(t *testing.T) (*Store, *runtimetest.Kubernetes, execution.Activation, program.Input, runtimewire.PoolConfig, *pgx.Conn) {
	t.Helper()
	s, dsn := database(t)
	ctx := slotContext(t)
	f := runtimetest.NewKubernetes(t, &runtimeLauncher{})
	cfg := testRuntimeConfig(&runtimeProvider{})
	cfg.Provider, cfg.HTTP, cfg.Pool.SettlementMode = f.Provider, f.Provider.RunnerHTTP(), "reserved_maximum_estimate"
	slotConfigure(t, ctx, s, 1, cfg)
	a, in := slotInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "wire"}, "a", cfg)
	return s, f, a, in, cfg, slotWitness(t, ctx, dsn)
}
func slotFinishCleanup(t *testing.T, ctx context.Context, s *Store, in program.Input) {
	t.Helper()
	for i := 0; i < 5; i++ {
		if e := s.ReconcileRuntimeCleanup(ctx, in.Scope, in.AgentID, in.DecisionID); e == nil {
			return
		}
	}
	t.Fatal("cleanup did not finish in five observations")
}
func TestSlotFreesOnlyAtExactTermination(t *testing.T) {
	for _, wrong := range []bool{false, true} {
		t.Run(map[bool]string{false: "boolean-only", true: "wrong-identity"}[wrong], func(t *testing.T) {
			s, dsn := database(t)
			ctx := slotContext(t)
			base := &slotBooleanProvider{&runtimeProvider{}}
			cfg := testRuntimeConfig(base.runtimeProvider)
			cfg.Provider = base
			if wrong {
				cfg.Provider = &slotWrongIdentityProvider{base}
			}
			slotConfigure(t, ctx, s, 1, cfg)
			in := physicalInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "held"}, "a", cfg)
			r, e := s.admitRuntime(ctx, in, cfg)
			if e != nil {
				t.Fatal(e)
			}
			var p runtimewire.Placement
			if e = json.Unmarshal(r.Placement, &p); e != nil {
				t.Fatal(e)
			}
			if won, err := s.runtimeTransition(ctx, in, "intent", "creating"); err != nil || !won {
				t.Fatal("dispatch setup", won, err)
			}
			o := runtimewire.Object{Binding: p.Binding, InputDigest: p.InputDigest, ExecutionIdentity: "container", RunnerURL: "https://fixture.invalid"}
			o.Binding.UID, o.Binding.PhysicalUID, o.Binding.Incarnation = "sandbox", "pod", "boot"
			raw, _ := json.Marshal(o)
			if _, e = s.pool.Exec(ctx, `UPDATE runtime_attempts SET object=$1,state='ready'`, raw); e != nil {
				t.Fatal(e)
			}
			e = s.ReconcileRuntimeCleanup(ctx, in.Scope, in.AgentID, in.DecisionID)
			if wrong {
				if !errors.Is(e, core.ErrConflict) {
					t.Fatal("identity mismatch", e)
				}
			} else if e != nil {
				t.Fatal(e)
			}
			w := slotWitness(t, ctx, dsn)
			if !slotHeld(t, ctx, w, r.Attempt) {
				t.Fatal("weak witness freed slot")
			}
			var cleanup, effect string
			if e = w.QueryRow(ctx, `SELECT r.cleanup,e.state FROM runtime_attempts r JOIN effects e ON e.org=r.org AND e.run=r.run AND e.operation=r.attempt`).Scan(&cleanup, &effect); e != nil {
				t.Fatal(e)
			}
			if !wrong && (cleanup != "confirmed" || effect != "succeeded") {
				t.Fatal("boolean receipt did not settle", cleanup, effect)
			}
			other := physicalInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "other"}, "a", cfg)
			if _, e = s.admitRuntime(ctx, other, cfg); !errors.Is(e, capacity.ErrBusy) {
				t.Fatal("held limit", e)
			}
			slotNoLoser(t, ctx, w, other)
			if e = slotClose(t, ctx, s, in.Scope); !errors.Is(e, core.ErrDenied) {
				t.Fatal("held slot closed", e)
			}
		})
	}
	t.Run("kubernetes-control", func(t *testing.T) {
		s, f, a, in, cfg, w := slotKubernetes(t)
		ctx := slotContext(t)
		if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
			t.Fatal(pr, e)
		}
		slotFinishCleanup(t, ctx, s, in)
		r, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
		if e != nil {
			t.Fatal(e)
		}
		var raw []byte
		if e = w.QueryRow(ctx, `SELECT cleanup_receipt FROM runtime_attempts WHERE attempt=$1`, r.Attempt).Scan(&raw); e != nil {
			t.Fatal(e)
		}
		var p runtimewire.Placement
		var receipt runtimewire.Object
		if json.Unmarshal(r.Placement, &p) != nil || json.Unmarshal(raw, &receipt) != nil || !f.Provider.ExactTermination(p, receipt) || slotHeld(t, ctx, w, r.Attempt) {
			t.Fatal("no exact termination/release")
		}
		_, other := slotInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "next"}, "a", cfg)
		if _, e = s.admitRuntime(ctx, other, cfg); e != nil {
			t.Fatal("slot not reusable", e)
		}
		if e = slotClose(t, ctx, s, in.Scope); e != nil {
			t.Fatal("healthy close", e)
		}
	})
}
func TestDispatchRefusedAfterSlotRelease(t *testing.T) {
	for _, release := range []bool{false, true} {
		t.Run(map[bool]string{false: "held-control", true: "released"}[release], func(t *testing.T) {
			s, f, a, in, cfg, w := slotKubernetes(t)
			ctx := slotContext(t)
			r, e := s.admitRuntime(ctx, in, cfg)
			if e != nil {
				t.Fatal(e)
			}
			// Obtain independent real-adapter evidence while the stored intent remains
			// undispatched. The public entry point must then check ownership before I/O.
			if release {
				var p runtimewire.Placement
				if e = json.Unmarshal(r.Placement, &p); e != nil {
					t.Fatal(e)
				}
				p.Credential = s.attemptKey(r.Attempt)
				o, e := f.Provider.Progress(ctx, p, runtimewire.Object{}, func(runtimewire.Object) error { return nil })
				if e != nil {
					t.Fatal(e)
				}
				prior := o
				for i := 0; i < 5 && !f.Provider.ExactTermination(p, o); i++ {
					next, _ := f.Provider.Cleanup(ctx, p, o, func(next runtimewire.Object) error { o = next; return nil })
					o = next
				}
				if !f.Provider.ExactTermination(p, o) {
					t.Fatal("no exact termination")
				}
				if e = s.mutate(ctx, in.Scope, func(tx pgx.Tx, _ core.Experiment) error {
					return releasePhysical(ctx, tx, in.Scope, in.AgentID, in.DecisionID, p, prior, o, cfg)
				}); e != nil {
					t.Fatal(e)
				}
				if slotHeld(t, ctx, w, r.Attempt) {
					t.Fatal("release failed")
				}
			}
			f.Mu.Lock()
			before := len(f.Requests)
			f.Mu.Unlock()
			var pr runtimewire.Progress
			if release {
				_, pr, e = s.RemoteStepProgress(ctx, a, in)
			} else {
				_, pr, e = runtimeStepToEnd(ctx, s, a, in)
			}
			f.Mu.Lock()
			after, executes := len(f.Requests), f.Executes
			f.Mu.Unlock()
			if release {
				if !errors.Is(e, core.ErrDenied) || after != before {
					t.Fatal("released dispatch reached wire", e, before, after)
				}
				got, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
				if e != nil || got.State != r.State || !bytes.Equal(got.Object, r.Object) {
					t.Fatal("denial changed attempt", e)
				}
			} else if e != nil || pr.State != runtimewire.Completed || after <= before || executes != 1 {
				t.Fatal("held control", pr, e, before, after, executes)
			}
		})
	}
}
func TestM23CancelledCreateKeepsSlot(t *testing.T) {
	for _, intent := range []bool{false, true} {
		t.Run(map[bool]string{false: "sandbox-post", true: "intent-no-object"}[intent], func(t *testing.T) {
			s, f, a, in, cfg, w := slotKubernetes(t)
			ctx := slotContext(t)
			if intent {
				if _, e := s.admitRuntime(ctx, in, cfg); e != nil {
					t.Fatal(e)
				}
			} else {
				entered, resume := make(chan struct{}), make(chan struct{})
				var once sync.Once
				release := func() { once.Do(func() { close(resume) }) }
				defer release()
				f.BeforeCreate = func() error {
					close(entered)
					select {
					case <-resume:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				done := make(chan error, 1)
				go func() { _, _, e := s.RemoteStepProgress(ctx, a, in); done <- e }()
				select {
				case <-entered:
				case e := <-done:
					t.Fatalf("no Sandbox POST: %v", e)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				fenceRetention(t, s, in.Scope)
				release()
				select {
				case e := <-done:
					if !errors.Is(e, core.ErrDenied) {
						t.Fatal("cancel failed to fence save", e)
					}
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
			}
			if e := s.ReconcileRuntimeCleanup(ctx, in.Scope, in.AgentID, in.DecisionID); !errors.Is(e, runtimewire.ErrUnknown) {
				t.Fatal("M-23 uncertainty", e)
			}
			r, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
			if e != nil {
				t.Fatal(e)
			}
			if !slotHeld(t, ctx, w, r.Attempt) {
				t.Fatal("cancel freed slot")
			}
			f.Mu.Lock()
			requests := append([]string(nil), f.Requests...)
			secrets := 0
			for k := range f.Objects {
				if strings.HasPrefix(k, "secrets/") {
					secrets++
				}
			}
			f.Mu.Unlock()
			wantEffect := "dispatched"
			if intent {
				wantEffect = "reserved"
				if r.State != "intent" || r.Object != nil || len(requests) != 0 {
					t.Fatal("intent dispatched", r.State, requests)
				}
			} else {
				post := false
				for _, q := range requests {
					if strings.HasPrefix(q, "POST ") && strings.HasSuffix(q, "/sandboxes") {
						post = true
					}
				}
				if !post || secrets != 0 || r.State != "creating" || !bytes.Contains(r.Object, []byte("sandbox_dispatched")) {
					t.Fatal("M-23 witness", r.State, string(r.Object), requests)
				}
			}
			var effect string
			var reserved int64
			if e = w.QueryRow(ctx, `SELECT e.state,x.reserved_micros FROM effects e JOIN experiments x ON x.org=e.org AND x.id=e.run WHERE e.operation=$1`, r.Attempt).Scan(&effect, &reserved); e != nil || effect != wantEffect || reserved != 10 {
				t.Fatal("M-23 liability", effect, reserved, e)
			}
			if e = slotClose(t, ctx, s, in.Scope); !errors.Is(e, core.ErrDenied) {
				t.Fatal("M-23 close", e)
			}
		})
	}
	t.Run("healthy-control", func(t *testing.T) {
		s, _, a, in, cfg, w := slotKubernetes(t)
		ctx := slotContext(t)
		if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
			t.Fatal(pr, e)
		}
		slotFinishCleanup(t, ctx, s, in)
		r, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
		if e != nil || slotHeld(t, ctx, w, r.Attempt) {
			t.Fatal("healthy slot release", e)
		}
		_, next := slotInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "next"}, "a", cfg)
		if _, e = s.admitRuntime(ctx, next, cfg); e != nil {
			t.Fatal("healthy admission", e)
		}
		if e = slotClose(t, ctx, s, in.Scope); e != nil {
			t.Fatal(e)
		}
		drainRetention(t, s, in.Scope, "closed")
	})
}
func TestResidueDelayFreesSlotKeepsCloseBlocked(t *testing.T) {
	s, f, _, in, cfg, w := slotKubernetes(t)
	ctx := slotContext(t)
	r, e := s.admitRuntime(ctx, in, cfg)
	if e != nil {
		t.Fatal(e)
	}
	var p runtimewire.Placement
	if e = json.Unmarshal(r.Placement, &p); e != nil {
		t.Fatal(e)
	}
	p.Credential = s.attemptKey(r.Attempt)
	if _, e = f.Provider.Progress(ctx, p, runtimewire.Object{}, s.providerSaver(ctx, in.Scope, in.AgentID, in.DecisionID, nil, &in)); e != nil {
		t.Fatal(e)
	}
	f.Mu.Lock()
	var secretKey string
	var secret map[string]any
	for k, v := range f.Objects {
		if strings.HasPrefix(k, "secrets/") {
			secretKey, secret = k, v
		}
	}
	f.Mu.Unlock()
	if secret == nil {
		t.Fatal("no Secret control")
	}
	for i := 0; i < 16; i++ {
		f.Mu.Lock()
		f.Objects[secretKey] = secret
		f.Mu.Unlock()
		if _, e = s.pool.Exec(ctx, `UPDATE runtime_cleanup_schedule SET next_at=now()-interval '1 second'`); e != nil {
			t.Fatal(e)
		}
		if e = s.DrainRuntimeCleanup(ctx); !errors.Is(e, runtimewire.ErrUnknown) {
			t.Fatal("residue cleanup", i, e)
		}
	}
	if slotHeld(t, ctx, w, r.Attempt) {
		t.Fatal("termination did not release slot")
	}
	var cleanup string
	var attempts int
	if e = w.QueryRow(ctx, `SELECT r.cleanup,q.attempts FROM runtime_attempts r JOIN runtime_cleanup_schedule q USING(org,run,agent,decision)`).Scan(&cleanup, &attempts); e != nil || cleanup == "confirmed" || attempts != 16 {
		t.Fatal(cleanup, attempts, e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE runtime_cleanup_schedule SET next_at=now()-interval '1 second'`); e != nil {
		t.Fatal(e)
	}
	if e = s.DrainRuntimeCleanup(ctx); !errors.Is(e, core.ErrNotFound) {
		t.Fatal("cleanup exceeded allowance", e)
	}
	_, other := slotInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "next"}, "a", cfg)
	if _, e = s.admitRuntime(ctx, other, cfg); e != nil {
		t.Fatal("terminated slot unavailable", e)
	}
	if e = slotClose(t, ctx, s, in.Scope); !errors.Is(e, core.ErrDenied) {
		t.Fatal("residue close", e)
	}
}

// slotInput is physicalInput on progress version 1: it registers the agent with progress version 1 and also
// gives the sealed activation.
func slotInput(t *testing.T, s *Store, k core.Scope, agent string, cfg runtimewire.PoolConfig) (execution.Activation, program.Input) {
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
