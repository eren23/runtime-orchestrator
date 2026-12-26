package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// runtimeInput is one OCI step on progress version 1: the pool of testRuntimeConfig, a registration
// with progress version 1, and the sealed activation with SchedulingVersion 1 and ProgressVersion 1.
func runtimeInput(t *testing.T) (*Store, *runtimeProvider, execution.Activation, program.Input) {
	t.Helper()
	s, _ := database(t)
	ctx := context.Background()
	p := &runtimeProvider{t: t, s: s, live: true}
	cfg := testRuntimeConfig(p)
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Micros: 10})
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(` {"exact":42} `)})
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	return s, p, a, n.Input
}

// Intent: runtime_authority_denied is the only quarantine reason. The unused reason stale_runtime_policy is refused.
func TestQuarantineRuntimeRefusesRemovedReason(t *testing.T) {
	s, _, _, in := runtimeInput(t)
	if e := s.QuarantineRuntime(context.Background(), in, "stale_runtime_policy"); !errors.Is(e, core.ErrInvalid) {
		t.Fatal("removed quarantine reason accepted", e)
	}
}
func TestRuntimePolicyChangeRetainsQuarantinedResult(t *testing.T) {
	s, p, a, in := runtimeInput(t)
	ctx := context.Background()
	if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	// Independent authority change at the exact result-before-decision seam.
	if _, e := s.pool.Exec(ctx, `UPDATE experiments SET revision=revision+1 WHERE org='org' AND id='run'`); e != nil {
		t.Fatal(e)
	}
	acts := execution.Activities{Store: s}
	if _, e := acts.ExecutionDecideScheduled(ctx, execution.ProgressStepInput{Activation: a, Step: execution.StepInput{Input: in}}); e == nil {
		t.Fatal("stale paid result silently reevaluated")
	}
	if e := s.BlockActivation(ctx, a, "progression_failed"); e != nil {
		t.Fatal(e)
	}
	// The progress path gives one reason for a policy change and a denial (executionDecideProgress).
	agent, _ := s.Agent(ctx, a.Scope, a.AgentID)
	if agent.Reason != "runtime_authority_denied" {
		t.Fatal("missing durable stale-result quarantine", agent.Reason)
	}
	var decisions, results int
	s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions)
	s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE result IS NOT NULL`).Scan(&results)
	if decisions != 0 || results != 1 || p.launch.calls != 1 {
		t.Fatal(decisions, results, p.launch.calls)
	}
	in.PolicyRevision++
	if _, _, e := s.RemoteStepProgress(ctx, a, in); !errors.Is(e, core.ErrConflict) {
		t.Fatal("rewritten evaluation revision accepted", e)
	}
}
func TestRuntimeUIDAndCancellationFenceBeforeExecute(t *testing.T) {
	for _, mode := range []string{"uid", "cancel", "route"} {
		t.Run(mode, func(t *testing.T) {
			s, p, a, in := runtimeInput(t)
			ctx := context.Background()
			cfg := testRuntimeConfig(p)
			r, e := s.admitRuntime(ctx, in, cfg)
			if e != nil {
				t.Fatal(e)
			}
			var placement runtimewire.Placement
			json.Unmarshal(r.Placement, &placement)
			placement.Credential = s.attemptKey(placement.Binding.Attempt)
			if _, e = s.runtimeTransition(ctx, in, "intent", "creating"); e != nil {
				t.Fatal(e)
			}
			obj, e := p.Create(ctx, placement)
			if e != nil {
				t.Fatal(e)
			}
			b, _ := json.Marshal(obj)
			s.pool.Exec(ctx, `UPDATE runtime_attempts SET state='ready',object=$1`, b)
			switch mode {
			case "uid":
				p.obj.Binding.UID = "replacement"
			case "cancel":
				s.pool.Exec(ctx, `UPDATE experiments SET fenced=true,revision=revision+1`)
			case "route":
				in.RoutingGeneration++
			}
			if _, pr, e := s.RemoteStepProgress(ctx, a, in); e == nil {
				t.Fatal("fence ignored", pr)
			}
			if p.launch.calls != 0 {
				t.Fatal("executed after fence")
			}
			x, _ := s.Get(ctx, in.Scope)
			if x.Reserved.Micros != 10 {
				t.Fatal("cleanup liability lost", x)
			}
		})
	}
}
func TestRuntimeAdmissionDisabledForeignAndStrictFinancial(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	p := &runtimeProvider{t: t, s: s}
	cfg := testRuntimeConfig(p)
	key := []byte(strings.Repeat("k", 32))
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, false); e == nil {
		t.Fatal("fixture in production")
	}
	cfg.Pool.FinancialMode = "strict"
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e == nil {
		t.Fatal("unsupported strict financial profile")
	}
	cfg = testRuntimeConfig(p)
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e != nil {
		t.Fatal(e)
	}
	o := &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}
	if _, e := s.runtimePool(core.Scope{OrganizationID: "foreign"}, o); !errors.Is(e, core.ErrDenied) {
		t.Fatal(e)
	}
	cfg.Pool.CPU++
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); !errors.Is(e, core.ErrConflict) {
		t.Fatal("mutable pool admitted", e)
	}
}

func TestInvalidRuntimeOutputStillRetainsReceipt(t *testing.T) {
	s, p, a, in := runtimeInput(t)
	p.launch.invalid = true
	if _, pr, e := runtimeStepToEnd(context.Background(), s, a, in); e == nil || pr.State != runtimewire.Completed {
		t.Fatal("invalid output admitted", pr, e)
	}
	var retained int
	s.pool.QueryRow(context.Background(), `SELECT count(*) FROM runtime_attempts WHERE result IS NOT NULL`).Scan(&retained)
	if retained != 1 {
		t.Fatal("incurred result/usage discarded", retained)
	}
}
func TestOCIDecisionRequiresMatchingDurableResult(t *testing.T) {
	s, _, _, in := runtimeInput(t)
	if _, e := s.RecordDecision(context.Background(), in, program.Output{State: []byte(`{}`)}); e == nil {
		t.Fatal("OCI journal accepted without durable runtime result")
	}
}
func TestLostExecuteReplyReconcilesWithoutRelaunch(t *testing.T) {
	s, p, a, in := runtimeInput(t)
	p.lostExecute = true
	ctx := context.Background()
	if _, pr, e := s.RemoteStepProgress(ctx, a, in); e != nil || pr.State == runtimewire.Completed {
		t.Fatal("ambiguous Execute must be reconcilable", pr, e)
	}
	if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	if p.launch.calls != 1 {
		t.Fatal("duplicate launch", p.launch.calls)
	}
}

func TestCancelledDispatchedAttemptCanCollectForAccounting(t *testing.T) {
	s, p, a, in := runtimeInput(t)
	p.lostExecute = true
	ctx := context.Background()
	if _, pr, e := s.RemoteStepProgress(ctx, a, in); e != nil || pr.State == runtimewire.Completed {
		t.Fatal(pr, e)
	}
	s.pool.Exec(ctx, `UPDATE experiments SET fenced=true,revision=revision+1`)
	if _, pr, e := runtimeStepToEnd(ctx, s, a, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal("cancelled paid result could not reconcile for accounting", pr, e)
	}
	acts := execution.Activities{Store: s}
	if _, e := acts.ExecutionDecideScheduled(ctx, execution.ProgressStepInput{Activation: a, Step: execution.StepInput{Input: in}}); e == nil {
		t.Fatal("cancelled result committed")
	}
	var results, decisions int
	s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE result IS NOT NULL`).Scan(&results)
	s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions)
	if results != 1 || decisions != 0 || p.launch.calls != 1 {
		t.Fatal(results, decisions, p.launch.calls)
	}
}

type concurrentInspectProvider struct {
	runtimewire.Provider
	arrived     chan struct{}
	release     chan struct{}
	inspections atomic.Int64
}

func (p *concurrentInspectProvider) Inspect(ctx context.Context, r runtimewire.Placement) (runtimewire.Object, error) {
	if p.inspections.Add(1) <= 2 {
		p.arrived <- struct{}{}
		select {
		case <-p.release:
		case <-ctx.Done():
			return runtimewire.Object{}, ctx.Err()
		}
	}
	return p.Provider.Inspect(ctx, r)
}

type executeCounter struct {
	base       http.RoundTripper
	executions atomic.Int64
}

func (c *executeCounter) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path == "/v1/Execute" {
		c.executions.Add(1)
	}
	return c.base.RoundTrip(r)
}
func TestLostCreateTwoConcurrentRecoverersOneExecutionAndJournal(t *testing.T) {
	s, p, a, in := runtimeInput(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	p.lost = true
	if _, pr, e := s.RemoteStepProgress(ctx, a, in); e != nil || pr.State == runtimewire.Completed || p.creates != 1 {
		t.Fatal("lost Create fault missing", pr, e, p.creates)
	}
	race := &concurrentInspectProvider{Provider: p, arrived: make(chan struct{}, 2), release: make(chan struct{})}
	counter := &executeCounter{base: http.DefaultTransport}
	cfg := testRuntimeConfig(p)
	cfg.Provider = race
	cfg.HTTP = &http.Client{Transport: counter}
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	// Two distinct store connections recover the same durable identity concurrently.
	dsn := s.pool.Config().ConnString()
	other, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, other)
	defer other.Close()
	if e = other.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	step := execution.ProgressStepInput{Activation: a, Step: execution.StepInput{Input: in}}
	done := make(chan error, 2)
	stores := []*Store{s, other}
	for _, store := range stores {
		go func(store *Store) {
			activities := execution.Activities{Store: store}
			_, e := activities.ExecutionDecideScheduled(ctx, step)
			done <- e
		}(store)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-race.arrived:
		case <-ctx.Done():
			t.Fatal("concurrent Inspect seam", ctx.Err())
		}
	}
	var attempts, holds, identified int
	if e = other.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM runtime_attempts),(SELECT count(*) FROM effects WHERE state='dispatched'),(SELECT count(*) FROM runtime_attempts WHERE object IS NOT NULL)`).Scan(&attempts, &holds, &identified); e != nil || attempts != 1 || holds != 1 || identified != 0 {
		t.Fatal("before reconciliation witness", attempts, holds, identified, e)
	}
	var physical int
	if e = other.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE NOT released`).Scan(&physical); e != nil || physical != 1 {
		t.Fatal("lost Create released or duplicated physical ownership", physical, e)
	}
	close(race.release)
	for i := 0; i < 2; i++ {
		select {
		case e = <-done:
			if e != nil {
				t.Fatal("unexpected recovery failure", e)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	// Later reads only observe the one attempt: no fresh attempt or Execute.
	retries := 0
	for activities := (execution.Activities{Store: other}); ; retries++ {
		r, e := activities.ExecutionDecideScheduled(ctx, step)
		if e != nil {
			t.Fatal(e)
		}
		if r.Progress.State == runtimewire.Completed {
			break
		}
		if retries == 200 {
			t.Fatal("the step did not end", r.Progress)
		}
		time.Sleep(10 * time.Millisecond)
	}
	p.server.Close() // joins HTTP handlers before reading independent launcher counters.
	var decisions, actions, results int
	if e = other.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_decisions),(SELECT count(*) FROM proposed_actions),(SELECT count(*) FROM runtime_attempts WHERE result IS NOT NULL)`).Scan(&decisions, &actions, &results); e != nil {
		t.Fatal(e)
	}
	if p.creates != 1 || p.launch.calls != 1 || counter.executions.Load() != 1 || decisions != 1 || actions != 1 || results != 1 {
		t.Fatal("duplicate outcome", p.creates, p.launch.calls, counter.executions.Load(), decisions, actions, results)
	}
	t.Logf("recoverers=2 allocations=%d Execute_requests=%d injected_launches=%d decisions=%d actions=%d results=%d bounded_read_retries=%d", p.creates, counter.executions.Load(), p.launch.calls, decisions, actions, results, retries)
}

// A pool whose memory value is not a multiple of 1 MiB stops the role at start. See the test of the same name
// in internal/runtime/kubernetes for the cause.
func TestMemoryNotMultipleOfMiBIsRefused(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	key := []byte(strings.Repeat("k", 32))
	for _, memory := range []int64{100000000, 64<<20 + 1024} {
		cfg := testRuntimeConfig(&runtimeProvider{t: t, s: s})
		cfg.Pool.Memory = memory
		if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); !errors.Is(e, core.ErrInvalid) {
			t.Errorf("memory %d: error=%v", memory, e)
		}
	}
	var pools int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_pools`).Scan(&pools); e != nil || pools != 0 {
		t.Fatal("a refused pool left a row", pools, e)
	}
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{testRuntimeConfig(&runtimeProvider{t: t, s: s})}, key, true); e != nil {
		t.Fatal("control: a multiple of 1 MiB must be valid", e)
	}
}
