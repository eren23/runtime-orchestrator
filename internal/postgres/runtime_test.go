package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runner"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type runtimeLauncher struct {
	output  []byte
	v2      bool
	calls   int
	invalid bool
	gateway bool
}

func (l *runtimeLauncher) Run(ctx context.Context, b []byte, limit int) ([]byte, error) {
	l.calls++
	if l.output != nil {
		return l.output, nil
	}
	if l.v2 {
		return runV2Fixture(b)
	}
	if l.invalid {
		return []byte(`{"garbage":true}`), nil
	}
	in, e := runtimewire.DecodeInput(b)
	if e != nil {
		return nil, e
	}
	if l.gateway {
		return runtimewire.OutputBytes(program.Output{State: in.Event.Data, Actions: []program.Action{{Kind: "gateway", Recipient: "b", Gateway: &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(` {"q":"hello"} `), Maximum: core.Budget{Micros: 5}}}}}), nil
	}
	return runtimewire.OutputBytes(program.Output{State: in.Event.Data, Actions: []program.Action{{Kind: "message", Recipient: "b", Message: in.Event.Data}}}), nil
}

type runtimeProvider struct {
	t           *testing.T
	s           *Store
	obj         runtimewire.Object
	server      *httptest.Server
	launch      runtimeLauncher
	creates     int
	lost        bool
	live        bool
	lostExecute bool
}

func (p *runtimeProvider) Create(ctx context.Context, r runtimewire.Placement) (runtimewire.Object, error) {
	p.creates++
	var n int
	if e := p.s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE attempt=$1`, r.Binding.Attempt).Scan(&n); e != nil || n != 1 {
		p.t.Fatal("create before committed intent", n, e)
	}
	var holds int
	if e := p.s.pool.QueryRow(ctx, `SELECT count(*) FROM effects WHERE operation=$1 AND state='dispatched' AND maximum_micros>0`, r.Binding.Attempt).Scan(&holds); e != nil || holds != 1 {
		p.t.Fatal("create before committed reservation/dispatch", holds, e)
	}
	b := r.Binding
	b.UID = "uid"
	b.PhysicalUID = "pod-1"
	srv, e := runner.New(p.t.TempDir(), b, r.Credential, &p.launch, 4<<20)
	if e != nil {
		p.t.Fatal(e)
	}
	srv.BindDiscovery(r.InputDigest)
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/Execute" {
			var saved []byte
			if e := p.s.pool.QueryRow(r.Context(), `SELECT object FROM runtime_attempts WHERE attempt=$1`, b.Attempt).Scan(&saved); e != nil || len(saved) == 0 {
				p.t.Error("Execute before durable provider identity", e)
			}
			var persisted runtimewire.Object
			if json.Unmarshal(saved, &persisted) != nil || persisted.Binding != srv.Identity() {
				p.t.Error("Execute binding differs from durable provider identity")
			}
		}
		if r.URL.Path == "/v1/Execute" && p.lostExecute {
			p.lostExecute = false
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, r)
			http.Error(w, "lost Execute reply", 503)
			return
		}
		srv.ServeHTTP(w, r)
	}))
	p.t.Cleanup(p.server.Close)
	p.obj = runtimewire.Object{Binding: srv.Identity(), InputDigest: r.InputDigest, RunnerURL: p.server.URL, ExecutionIdentity: "container"}
	if p.lost {
		return runtimewire.Object{}, errors.New("lost create reply")
	}
	return p.obj, nil
}
func (p *runtimeProvider) Inspect(context.Context, runtimewire.Placement) (runtimewire.Object, error) {
	if p.obj.Binding.UID == "" {
		return runtimewire.Object{}, runtimewire.ErrUnknown
	}
	return p.obj, nil
}
func (p *runtimeProvider) Delete(context.Context, runtimewire.Placement, runtimewire.Object) (runtimewire.Object, error) {
	o := p.obj
	if !p.live {
		o.Terminated = true
		o.BillingFinal = true
		o.Usage = core.Budget{Micros: 3}
	}
	return o, nil
}
func testRuntimeConfig(p *runtimeProvider) runtimewire.PoolConfig {
	return runtimewire.PoolConfig{Pool: runtimewire.Pool{ID: "p", Revision: "r1", ProfileRevision: "bounded-v1", Image: "example/app@sha256:" + strings.Repeat("a", 64), Qualification: "fixture", FinancialMode: "estimated", CPU: 100, Memory: 64 << 20, ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15, OutputLimit: 131072, Maximum: core.Budget{Micros: 10}}, Organizations: []string{"org"}, Provider: p, TestOnly: true}
}

// Intent: runtime pools serve only OCI steps, and an OCI step runs only on progress version 1. A pool on
// progress version 0 is refused when the runtime configuration loads, with an error that names the field.
// No pool row is written.
func TestConfigureRuntimeRefusesProgressZeroPool(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	// A valid pool comes first, so a check inside the write loop would store it before the refusal.
	good := testRuntimeConfig(&runtimeProvider{})
	cfg := good
	cfg.Pool.ID = good.Pool.ID + "zero"
	cfg.Pool.ProgressVersion, cfg.Pool.ProvisionSeconds, cfg.Pool.Seconds = 0, 0, 30
	e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{good, cfg}, []byte(strings.Repeat("k", 32)), true)
	if !errors.Is(e, ErrProgressZeroPool) || !errors.Is(e, core.ErrInvalid) || !strings.Contains(fmt.Sprint(e), "progress_version 1") {
		t.Fatal("pool on progress version 0 accepted", e)
	}
	var n int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_pools`).Scan(&n); e != nil || n != 0 {
		t.Fatal("refused pool stored", n, e)
	}
}

func TestConfigureRuntimeStoresNoPoolOfAnInvalidCatalog(t *testing.T) {
	good := testRuntimeConfig(&runtimeProvider{})
	badMemory := good
	badMemory.Pool.ID = good.Pool.ID + "mem"
	badMemory.Pool.Memory = 100000000
	badLimit := good
	badLimit.Pool.ID, badLimit.Pool.CPULimit = good.Pool.ID+"limit", good.Pool.CPU-1
	for name, c := range map[string]struct {
		configs []runtimewire.PoolConfig
		want    error
	}{
		"invalid field":           {[]runtimewire.PoolConfig{good, badMemory}, core.ErrInvalid},
		"CPU limit below request": {[]runtimewire.PoolConfig{good, badLimit}, core.ErrInvalid},
		"duplicate id":            {[]runtimewire.PoolConfig{good, good}, core.ErrConflict},
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			if e := s.ConfigureRuntime(ctx, c.configs, []byte(strings.Repeat("k", 32)), true); !errors.Is(e, c.want) {
				t.Fatal("invalid catalog accepted", e)
			}
			var n int
			if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM execution_pools`).Scan(&n); e != nil || n != 0 {
				t.Fatal("pool of an invalid catalog stored", n, e)
			}
		})
	}
}

// runtimeStepToEnd reads the progress of one step until it is completed or failed, or until a read gives an error.
// ponytail: at most 200 reads 10 ms apart; each fixture step ends well inside 2 s.
func runtimeStepToEnd(ctx context.Context, s *Store, a execution.Activation, in program.Input) (program.Output, runtimewire.Progress, error) {
	for i := 1; ; i++ {
		out, p, e := s.RemoteStepProgress(ctx, a, in)
		if e != nil || p.State == runtimewire.Completed || p.State == runtimewire.Failed || i == 200 {
			return out, p, e
		}
		time.Sleep(10 * time.Millisecond)
	}
}
func TestRuntimeResultDurableBeforeDecisionAndNoFreshRetry(t *testing.T) {
	s, dsn := database(t)
	ctx := context.Background()
	p := &runtimeProvider{t: t, s: s, lost: true, live: true}
	cfg := testRuntimeConfig(p)
	key := []byte(strings.Repeat("k", 32))
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 20}); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	prog := program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}}
	a := registerProgress(t, s, k, "a", prog)
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(` {"n":9007199254740993,"s":"<>&"} `)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	// The lost Create reply leaves the step open: the read gives no error and no result.
	if _, pr, e := s.RemoteStepProgress(ctx, a, n.Input); e != nil || pr.State == runtimewire.Completed || p.creates != 1 {
		t.Fatal("lost create reply not injected", pr, e, p.creates)
	}
	out, pr, e := runtimeStepToEnd(ctx, s, a, n.Input)
	if e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	if !bytes.Equal(out.State, n.Input.Event.Data) {
		t.Fatal("exact bytes lost")
	}
	var results, decisions int
	s.pool.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE result IS NOT NULL`).Scan(&results)
	s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions)
	if results != 1 || decisions != 0 {
		t.Fatal("result not durably before decision", results, decisions)
	}
	x, _ := s.Get(ctx, k)
	if x.Reserved.Micros != 10 {
		t.Fatal("live cleanup liability released", x)
	}
	reopened, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, reopened)
	defer reopened.Close()
	if e = reopened.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e != nil {
		t.Fatal(e)
	}
	acts := execution.Activities{Store: reopened}
	step := execution.ProgressStepInput{Activation: a, Step: execution.StepInput{Input: n.Input}}
	if r, e := acts.ExecutionDecideScheduled(ctx, step); e != nil || r.Progress.State != runtimewire.Completed {
		t.Fatal(r, e)
	}
	// The committed decision reply may be lost independently of the runtime
	// reply. Journal replay must retain bytes without another paid invocation.
	for i := 0; i < 2; i++ {
		if r, e := acts.ExecutionDecideScheduled(ctx, step); e != nil || r.Progress.State != runtimewire.Completed {
			t.Fatal(r, e)
		}
		replay, found, err := reopened.ReadDecision(ctx, n.Input)
		if err != nil || !found || !bytes.Equal(replay.State, n.Input.Event.Data) || !bytes.Equal(replay.Actions[0].Message, n.Input.Event.Data) {
			t.Fatal("exact paid journal replay", replay, found, err)
		}
	}
	if p.creates != 1 || p.launch.calls != 1 {
		t.Fatal("journal replay invoked paid runtime", p.creates, p.launch.calls)
	}
	if _, e = s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	var inbox int
	s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&inbox)
	if inbox != 1 || p.creates != 1 || p.launch.calls != 1 {
		t.Fatal(inbox, p.creates, p.launch.calls)
	}
	if e = s.BlockActivation(ctx, a, "progression_failed"); e != nil {
		t.Fatal(e)
	}
	// The decision of the step is in the journal, so the retry goes on after it and has no step to run.
	if _, e = s.RetryAgent(ctx, k, "a", execution.Retry{Version: 1, OperationID: "retry", IdempotencyKey: "retry", ExpectedRevision: 1, ExpectedGeneration: 1}); e != nil {
		t.Fatal(e)
	}
	a.Generation = 2
	a.Seal()
	if n, e := s.NextInput(ctx, a); e != nil || !n.Closed || p.creates != 1 || p.launch.calls != 1 {
		t.Fatal("the retry ran the paid step again", n, e, p.creates, p.launch.calls)
	}
	p.live = false
	if e = s.ReconcileRuntimeCleanup(ctx, k, "a", n.Input.DecisionID); e != nil {
		t.Fatal(e)
	}
	x, _ = s.Get(ctx, k)
	if x.Reserved.Micros != 0 || x.Used.Micros != 3 {
		t.Fatal(x)
	}
	_ = json.Valid
}
