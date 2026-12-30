package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	router "github.com/eren23/runtime-orchestrator/internal/integration/openrouter"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// modelWitness supplies synthetic observations at the Ledger boundary. It has
// no HTTP, SDK, provider parser or price calculator. Real PostgreSQL remains
// responsible for ownership, limits, accounting, recovery and retained reads.
type modelWitness struct {
	mu                           sync.Mutex
	operations                   []string
	fail, status, text           string
	count                        int64
	countDelay                   time.Duration
	afterCount                   func()
	countUnavailable, unverified bool
}

func (w *modelWitness) record(operation string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.operations = append(w.operations, operation)
}

type modelProtocol struct {
	ledger    integration.Ledger
	admission integration.Admission
	witness   *modelWitness
}

func modelProtocolAdmission() integration.Admission {
	raw := []byte(`{"fixture":"counted-ledger-protocol","revision":"fixture-v1"}`)
	return integration.Admission{ConfigDigest: program.Digest(raw), Configuration: raw, Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 500000}, CountAllowance: 10}
}

func newModelProtocol(ledger integration.Ledger, witness *modelWitness) *modelProtocol {
	return &modelProtocol{ledger: ledger, admission: modelProtocolAdmission(), witness: witness}
}

func modelAdapter(t *testing.T, s *Store, witness *modelWitness) *modelProtocol {
	t.Helper()
	a := newModelProtocol(s, witness)
	if e := s.ConfigureGateways(context.Background(), []runtimewire.GatewayConfig{{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Tokens: 10000, Micros: 100000}, ProgressVersion: 1, DeadlineSeconds: 60, ConfigurationDigest: a.admission.ConfigDigest, Transport: a, Reconcile: true}}); e != nil {
		t.Fatal(e)
	}
	return a
}

// modelScenario runs ledger invariants with both the counted protocol fixture
// and the shipped OpenRouter adapter. The latter's witness is its HTTP transport.
type modelScenario struct {
	openrouter bool
	fixture    *modelWitness
	wire       *routerHTTP
}

func eachModelAdapter(t *testing.T, scenario func(*testing.T, *modelScenario)) {
	t.Helper()
	for _, name := range []string{"counted-fixture", "openrouter"} {
		t.Run(name, func(t *testing.T) {
			scenario(t, &modelScenario{openrouter: name == "openrouter", fixture: &modelWitness{}, wire: &routerHTTP{}})
		})
	}
}

func (m *modelScenario) adapter(t *testing.T, s *Store, ledger integration.Ledger) runtimewire.GatewayProgressTransport {
	t.Helper()
	if m.openrouter {
		return routerAdapterWith(t, s, ledger, m.wire, routerConfig())
	}
	a := modelAdapter(t, s, m.fixture)
	a.ledger = ledger
	return a
}

func (m *modelScenario) seen() string {
	if m.openrouter {
		return m.wire.seen()
	}
	m.fixture.mu.Lock()
	defer m.fixture.mu.Unlock()
	return strings.Join(m.fixture.operations, ",")
}

// want spells the expected protocol operations in the actual transport's terms.
// OpenRouter has no remote count or cancel; accounting reads its generation ID.
func (m *modelScenario) want(operations ...string) string {
	if !m.openrouter {
		return strings.Join(operations, ",")
	}
	var requests []string
	for _, operation := range operations {
		switch operation {
		case "count":
		case "create":
			requests = append(requests, "POST /api/v1/chat/completions")
		case "lookup", "cancel":
			requests = append(requests, "GET /api/v1/generation?id=gen-1")
		default:
			panic("unknown model scenario operation: " + operation)
		}
	}
	return strings.Join(requests, ",")
}

func (m *modelScenario) countAllowance() int64 {
	if m.openrouter {
		return 0
	}
	return 10
}

func (a *modelProtocol) InvokeProgress(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	ctx, stop := integration.Bound(ctx, q, true)
	defer stop()
	if _, e := integration.TextInput(q); e != nil {
		if q.ProgressVersion != 1 || q.Deadline == nil || q.Proposal.Validate() != nil {
			return runtimewire.GatewayProgress{}, e
		}
		op, e := a.ledger.RejectModel(ctx, q, a.admission, integration.Terminal(q, "", "rejected", "invalid_arguments", "", integration.Usage{}))
		return integration.Observe(q, op), e
	}
	op, won, e := a.ledger.BeginModel(ctx, q, a.admission)
	if e != nil {
		if errors.Is(e, core.ErrDenied) || errors.Is(e, core.ErrExhausted) {
			op, e = a.ledger.RejectModel(ctx, q, a.admission, integration.Terminal(q, "", "rejected", "admission_denied", "", integration.Usage{}))
			return integration.Observe(q, op), e
		}
		return runtimewire.GatewayProgress{}, e
	}
	if !won {
		return integration.Observe(q, op), nil
	}
	if e = a.ledger.FreshModelAuthority(ctx, q, op.AuthorityGeneration); e != nil {
		return runtimewire.GatewayProgress{}, e
	}
	a.witness.record("count")
	if a.witness.countDelay > 0 {
		countCtx, stopCount := context.WithTimeout(ctx, 2*time.Second)
		defer stopCount()
		select {
		case <-time.After(a.witness.countDelay):
		case <-countCtx.Done():
			if ctx.Err() != nil {
				return runtimewire.GatewayProgress{}, ctx.Err()
			}
			return integration.Reject(ctx, a.ledger, q, a.admission.ConfigDigest, "count_timeout")
		}
	}
	if a.witness.afterCount != nil {
		a.witness.afterCount()
	}
	if a.witness.countUnavailable {
		return integration.Reject(ctx, a.ledger, q, a.admission.ConfigDigest, "unverified_preflight")
	}
	input := a.witness.count
	if input == 0 {
		input = 100
	}
	// Independent fixed scenario quote, not a provider price calculation.
	won, e = a.ledger.DispatchModel(ctx, q, a.admission, input, 2048, 20980)
	if e != nil {
		if errors.Is(e, core.ErrDenied) || errors.Is(e, core.ErrExhausted) {
			return integration.Reject(ctx, a.ledger, q, a.admission.ConfigDigest, "preflight_denied")
		}
		return integration.Observe(q, op), e
	}
	if !won {
		op, e = a.ledger.ReadModel(ctx, q, a.admission.ConfigDigest)
		return integration.Observe(q, op), e
	}
	if e = a.ledger.FreshModelAuthority(ctx, q, op.AuthorityGeneration); e != nil {
		return runtimewire.GatewayProgress{}, e
	}
	a.witness.record("create")
	if a.witness.fail != "" {
		return integration.Observe(q, integration.Operation{State: "dispatched"}), nil
	}
	finish, cancel := integration.FinishContext(ctx)
	defer cancel()
	if e = a.ledger.BindModelID(finish, q, a.admission.ConfigDigest, "resp_original"); e != nil {
		return integration.Observe(q, integration.Operation{State: "dispatched"}), e
	}
	return integration.Observe(q, integration.Operation{State: "dispatched", ProviderID: "resp_original"}), nil
}

func (a *modelProtocol) observe(ctx context.Context, q runtimewire.GatewayRequest, op integration.Operation) (runtimewire.GatewayProgress, error) {
	pending := integration.Observe(q, op)
	if a.witness.unverified {
		pending.Progress.State = runtimewire.Unknown
		return pending, nil
	}
	if a.witness.status == "queued" {
		return pending, nil
	}
	status, text := a.witness.status, a.witness.text
	if status == "" {
		status = "completed"
	}
	if status == "completed" && text == "" {
		text = "answer"
	}
	if status != "completed" {
		text = ""
	}
	usage := integration.Usage{Input: 100, Cached: 20, CacheWrite: 10, Output: 30, Reasoning: 12, Total: 130, Micros: 467, Raw: []byte(`{"fixture_usage":{"input":100,"output":30,"total":130,"micros":467}}`)}
	terminal := integration.Terminal(q, op.ProviderID, status, status, text, usage)
	if e := a.ledger.CompleteModel(ctx, q, a.admission.ConfigDigest, terminal); e != nil {
		return pending, e
	}
	return integration.Observe(q, terminal), nil
}

func (a *modelProtocol) LookupProgress(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	ctx, stop := integration.Bound(ctx, q, false)
	defer stop()
	op, e := a.ledger.ReadModel(ctx, q, a.admission.ConfigDigest)
	if e != nil {
		return runtimewire.GatewayProgress{}, e
	}
	if op.State == "terminal" || op.ProviderID == "" {
		return integration.Observe(q, op), nil
	}
	a.witness.record("lookup")
	return a.observe(ctx, q, op)
}

func (a *modelProtocol) ReconcileAccounting(ctx context.Context, q runtimewire.GatewayRequest, cancel bool) (runtimewire.GatewayResult, error) {
	ctx, stop := integration.Bound(ctx, q, false)
	defer stop()
	op, e := a.ledger.ReadModel(ctx, q, a.admission.ConfigDigest)
	if e != nil {
		return runtimewire.GatewayResult{}, e
	}
	if op.State == "terminal" {
		return op.Result, nil
	}
	if op.State == "counting" && time.Now().After(*q.Deadline) {
		p, e := integration.Reject(ctx, a.ledger, q, a.admission.ConfigDigest, "preflight_abandoned")
		return p.Result, e
	}
	if op.ProviderID == "" {
		return runtimewire.GatewayResult{}, runtimewire.ErrUnknown
	}
	operation := "lookup"
	if cancel {
		operation = "cancel"
	}
	a.witness.record(operation)
	p, e := a.observe(ctx, q, op)
	if e == nil && p.Progress.State != runtimewire.Completed {
		e = runtimewire.ErrUnknown
	}
	return p.Result, e
}

func (a *modelProtocol) Invoke(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	p, e := a.InvokeProgress(ctx, q)
	if e == nil && p.Progress.State != runtimewire.Completed {
		e = runtimewire.ErrUnknown
	}
	return p.Result, e
}
func (a *modelProtocol) Lookup(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	p, e := a.LookupProgress(ctx, q)
	if e == nil && p.Progress.State != runtimewire.Completed {
		e = runtimewire.ErrUnknown
	}
	return p.Result, e
}

func TestModelProviderOneCreateKnownIDRecoveryAndUsage(t *testing.T) {
	s, dsn := database(t)
	q := modelRequest(t, s)
	f := &modelWitness{}
	a := modelAdapter(t, s, f)
	p, e := a.InvokeProgress(context.Background(), q)
	if e != nil || p.Progress.State != runtimewire.Running {
		t.Fatal(p, e)
	}
	reopened, e := Open(context.Background(), dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, reopened)
	defer reopened.Close()
	a = modelAdapter(t, reopened, f)
	p, e = a.LookupProgress(context.Background(), q)
	if e != nil || p.Progress.State != runtimewire.Completed || p.Result.Usage.Tokens != 130 || p.Result.Usage.Micros != 467 {
		t.Fatal(p, e)
	}
	if e = s.Settle(context.Background(), q.Scope, q.Key, core.Succeeded, p.Result.Usage); e != nil {
		t.Fatal(e)
	}
	x, readErr := s.Get(context.Background(), q.Scope)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if x.Reserved.Micros != 10 || x.Used.Micros != 467 {
		t.Fatal("count uncertainty lost", x)
	}
	again, e := a.InvokeProgress(context.Background(), q)
	if e != nil || again.Result.ResponseDigest != p.Result.ResponseDigest {
		t.Fatal(again, e)
	}
	if strings.Join(f.operations, ",") != "count,create,lookup" {
		t.Fatal(f.operations)
	}
}

// Fault: a lost create reply has no ID. Witness: protocol operations and SQL budget.
// Verdict: replays never create again and retain the entire reservation.
// HTTP status failures belong to TestOpenRouterNoGenerationIDHoldsAndNeverRepeats.
func TestModelProviderNoIDNeverCreatesAgain(t *testing.T) {
	for _, fail := range []string{"lost"} {
		t.Run(fail, func(t *testing.T) {
			s, _ := database(t)
			q := modelRequest(t, s)
			f := &modelWitness{fail: fail}
			a := modelAdapter(t, s, f)
			for i := 0; i < 3; i++ {
				p, e := a.InvokeProgress(context.Background(), q)
				if e != nil || p.Progress.State != runtimewire.Unknown {
					t.Fatal(p, e)
				}
			}
			p, e := a.LookupProgress(context.Background(), q)
			if e != nil || p.Progress.State != runtimewire.Unknown {
				t.Fatal(p, e)
			}
			if len(f.operations) != 2 {
				t.Fatal("duplicate protocol dispatch", f.operations)
			}
			x, readErr := s.Get(context.Background(), q.Scope)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if x.Reserved.Micros != q.Proposal.Maximum.Micros {
				t.Fatal(x)
			}
		})
	}
}
func TestModelProviderTerminalDispositionsRetainUsage(t *testing.T) {
	for _, status := range []string{"completed", "failed", "cancelled", "incomplete", "oversize"} {
		t.Run(status, func(t *testing.T) {
			s, _ := database(t)
			q := modelRequest(t, s)
			f := &modelWitness{status: status}
			if status == "oversize" {
				f.status = "completed"
				f.text = strings.Repeat("x", 17000)
			}
			a := modelAdapter(t, s, f)
			if _, e := a.InvokeProgress(context.Background(), q); e != nil {
				t.Fatal(e)
			}
			p, e := a.LookupProgress(context.Background(), q)
			if e != nil || p.Progress.State != runtimewire.Completed || p.Result.Usage.Tokens != 130 || len(p.Result.Response) > 16384 {
				t.Fatal(p, e)
			}
			var body map[string]any
			if e = json.Unmarshal(p.Result.Response, &body); e != nil {
				t.Fatal(e)
			}
			if status == "oversize" && body["disposition"] != "output_too_large" {
				t.Fatal(body)
			}
		})
	}
}
func TestModelProviderRejectsOverridesBeforeCount(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	f := &modelWitness{}
	a := modelAdapter(t, s, f)
	for _, args := range []string{`{"input":"hello","model":"other"}`, `{"input":"hello","url":"https://evil.invalid"}`, `{"input":"hello","max_output_tokens":9000}`, `{"input":"a","input":"b"}`} {
		bad := q
		bad.Proposal.Arguments = []byte(args)
		if _, e := a.InvokeProgress(context.Background(), bad); e == nil {
			t.Fatal("override accepted", args)
		}
	}
	if len(f.operations) != 0 {
		t.Fatal(f.operations)
	}
}

var _ integration.AccountingTransport = (*modelProtocol)(nil)

// Fault: the deadline is over before a worker can collect the paid result.
// Witness: adapter requests, proposed action, recipient inbox and SQL budget.
// Verdict: accounting settles 467 micro-USD and delivers what the ledger knows, one
// time. OpenRouter reads cost by generation ID; it has no cancel endpoint.
func TestModelAccountingAfterTheDeadlineDeliversOnce(t *testing.T) {
	eachModelAdapter(t, func(t *testing.T, m *modelScenario) {
		s, _ := database(t)
		ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		q := routerDeadline(t, s, modelRequest(t, s), 900*time.Millisecond)
		// Lose the streamed reply after the ID. The independent cost lookup reports
		// the same measured usage as the counted fixture, without recovering text.
		m.wire.cut = true
		m.wire.closed = make(chan struct{})
		m.wire.lookup = `{"data":{"id":"gen-1","total_cost":0.000467,"native_tokens_prompt":100,"native_tokens_completion":30,"finish_reason":"stop"}}`
		a := m.adapter(t, s, s)
		if _, e := a.InvokeProgress(ctx, q); e != nil {
			t.Fatal(e)
		}
		if m.openrouter {
			select {
			case <-m.wire.closed:
			case <-ctx.Done():
				t.Fatal("stream did not close", ctx.Err())
			}
		}
		time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
		if e := s.DrainModelAccounting(ctx); e != nil {
			t.Fatal(e)
		}
		var state, reason string
		var inbox int
		if e := s.pool.QueryRow(ctx, `SELECT state,reason FROM proposed_actions WHERE action=$1`, q.Action).Scan(&state, &reason); e != nil {
			t.Fatal(e)
		}
		if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&inbox); e != nil {
			t.Fatal(e)
		}
		x, readErr := s.Get(ctx, q.Scope)
		if readErr != nil {
			t.Fatal(readErr)
		}
		event, why := `{"disposition":"completed","text":"answer"}`, ""
		if m.openrouter {
			event, why = lostEvent, "reply_lost"
		}
		var raw []byte
		if e := s.pool.QueryRow(ctx, `SELECT request FROM agent_inbox WHERE agent='b'`).Scan(&raw); e != nil {
			t.Fatal(e)
		}
		if sub, e := decodeSubmission(raw); e != nil || string(sub.Data) != event {
			t.Fatal(sub, e)
		}
		if state != "delivered" || reason != why || inbox != 1 || x.Used.Micros != 467 || x.Used.Tokens != 130 || x.Reserved.Micros != m.countAllowance() {
			t.Fatal(state, reason, inbox, x)
		}
		if m.seen() != m.want("count", "create", "cancel") {
			t.Fatal(m.seen())
		}
		w := routerWitness(t, s)
		if w.State != "terminal" || w.Used != 467 || w.HeldInput != 0 || w.HeldOutput != 0 || w.HeldMicros != m.countAllowance() {
			t.Fatalf("accounting witness: %+v", w)
		}
		if e := s.DrainModelAccounting(ctx); !errors.Is(e, core.ErrNotFound) {
			t.Fatal(e)
		}
		if m.seen() != m.want("count", "create", "cancel") {
			t.Fatal("accounting repeated provider I/O", m.seen())
		}
	})
}

func TestModelGatewayDeadlineIsBoundAtAdmission(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	cfg := runtimewire.GatewayConfig{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Micros: 5}, ProgressVersion: 1, DeadlineSeconds: 60, Transport: progressTransportStub{}, Reconcile: true}
	_, a, p := progressGatewaySetup(t, s, cfg)
	before := time.Now()
	q, _, _, e := s.reserveGateway(ctx, a, p)
	if e != nil || q.Deadline == nil || q.Deadline.After(before.Add(61*time.Second)) || q.Deadline.Before(before.Add(59*time.Second)) {
		t.Fatal(q, e)
	}
	again, _, _, e := s.reserveGateway(ctx, a, p)
	if e != nil || !again.Deadline.Equal(*q.Deadline) {
		t.Fatal(again, e)
	}
}

type progressTransportStub struct{}

func (progressTransportStub) Invoke(context.Context, runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	return runtimewire.GatewayResult{}, runtimewire.ErrUnknown
}
func (progressTransportStub) Lookup(context.Context, runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	return runtimewire.GatewayResult{}, runtimewire.ErrUnknown
}
func (progressTransportStub) InvokeProgress(context.Context, runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	return runtimewire.GatewayProgress{}, runtimewire.ErrUnknown
}
func (progressTransportStub) LookupProgress(context.Context, runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	return runtimewire.GatewayProgress{}, runtimewire.ErrUnknown
}

// Fault: failed/slow counts and lost preflight authority. Witness: the operation
// record, elapsed time and SQL budget. Verdict: no generation, zero usage, only
// the uncertain count allowance retained; every observation ends within 2.5 s.
func TestModelPreflightFailureNeverCreatesAndReleasesGeneration(t *testing.T) {
	for _, mode := range []string{"count_error", "count_timeout", "input_cap", "revoked", "paused", "invalid_arguments", "insufficient_maximum"} {
		t.Run(mode, func(t *testing.T) {
			s, _ := database(t)
			q := modelRequest(t, s)
			f := &modelWitness{}
			ctx := context.Background()
			switch mode {
			case "count_error":
				f.countUnavailable = true
			case "count_timeout":
				f.countDelay = 3 * time.Second
			case "input_cap":
				f.count = 24001
			case "revoked":
				f.afterCount = func() {
					_, e := s.pool.Exec(ctx, `UPDATE agent_states SET action_policy='{"role":"worker","gateway_targets":[],"gateway_uses":0}'`)
					if e != nil {
						t.Error(e)
					}
				}
			case "paused":
				f.afterCount = func() {
					_, e := s.pool.Exec(ctx, `UPDATE experiments SET paused=true`)
					if e != nil {
						t.Error(e)
					}
				}
			case "invalid_arguments":
				q.Proposal.Arguments = []byte(`{"input":"hello","model":"override"}`)
				raw, _ := json.Marshal(q)
				if _, err := s.pool.Exec(ctx, `UPDATE gateway_attempts SET request=$1`, raw); err != nil {
					t.Fatal(err)
				}
			case "insufficient_maximum":
				q.Proposal.Maximum.Micros = 10
				raw, _ := json.Marshal(q)
				if _, err := s.pool.Exec(ctx, `UPDATE gateway_attempts SET request=$1`, raw); err != nil {
					t.Fatal(err)
				}
				if _, err := s.pool.Exec(ctx, `UPDATE effects SET maximum_micros=10`); err != nil {
					t.Fatal(err)
				}
				if _, err := s.pool.Exec(ctx, `UPDATE experiments SET reserved_micros=10`); err != nil {
					t.Fatal(err)
				}
			}
			a := modelAdapter(t, s, f)
			start := time.Now()
			p, e := a.InvokeProgress(ctx, q)
			if elapsed := time.Since(start); elapsed > 2500*time.Millisecond {
				t.Fatal("count exceeded two-second deadline", elapsed)
			}
			if e != nil || p.Progress.State != runtimewire.Completed || p.Result.Usage != (core.Budget{}) {
				t.Fatal("definitive unused generation", p, e)
			}
			if mode == "invalid_arguments" {
				again, e := a.LookupProgress(ctx, q)
				if e != nil || again.Result.ResponseDigest != p.Result.ResponseDigest {
					t.Fatal("rejected result lost on lookup", again, e)
				}
			}
			if e = s.Settle(ctx, q.Scope, q.Key, core.Succeeded, p.Result.Usage); e != nil {
				t.Fatal(e)
			}
			x, readErr := s.Get(ctx, q.Scope)
			if readErr != nil {
				t.Fatal(readErr)
			}
			want := int64(10)
			calls := 1
			if mode == "insufficient_maximum" || mode == "invalid_arguments" {
				want = 0
				calls = 0
			}
			if x.Reserved.Micros != want || x.Used != (core.Budget{}) || len(f.operations) != calls {
				t.Fatal(x, f.operations)
			}
			if calls == 1 && f.operations[0] != "count" {
				t.Fatal("preflight created a generation", f.operations)
			}
		})
	}
}

// Fault: two independent connectors race the same action. Witness: both adapter
// request records and SQL effects/call count. Verdict: one paid create, one count
// claim, and only the counted fixture owns a separate count-liability partition.
func TestModelConcurrentConnectorsSubmitOneCountAndCreate(t *testing.T) {
	eachModelAdapter(t, func(t *testing.T, m *modelScenario) {
		s, dsn := database(t)
		q := modelRequest(t, s)
		ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		other, e := Open(ctx, dsn)
		if e != nil {
			t.Fatal(e)
		}
		bindFixtureRecovery(t, other)
		defer other.Close()
		m.fixture.countDelay = 100 * time.Millisecond
		one, two := m.adapter(t, s, s), m.adapter(t, other, other)
		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for _, a := range []runtimewire.GatewayProgressTransport{one, two} {
			wg.Add(1)
			go func(a runtimewire.GatewayProgressTransport) {
				defer wg.Done()
				<-start
				_, e := a.InvokeProgress(ctx, q)
				errs <- e
			}(a)
		}
		close(start)
		wg.Wait()
		close(errs)
		for e := range errs {
			if e != nil {
				t.Fatal(e)
			}
		}
		if m.seen() != m.want("count", "create") {
			t.Fatal(m.seen())
		}
		var n, counts, claims int
		if err := s.pool.QueryRow(ctx, `SELECT count(*),count(*) FILTER (WHERE operation=$1) FROM effects`, q.Key+"-count").Scan(&n, &counts); err != nil {
			t.Fatal(err)
		}
		wantEffects, wantCounts := 2, 1
		if m.openrouter {
			wantEffects, wantCounts = 1, 0
		}
		if n != wantEffects || counts != wantCounts {
			t.Fatal("duplicate count partition", n, counts)
		}
		if err := s.pool.QueryRow(ctx, `SELECT calls FROM model_run_usage`).Scan(&claims); err != nil || claims != 1 {
			t.Fatal("duplicate model claim", claims, err)
		}
		x, err := s.Get(ctx, q.Scope)
		if err != nil || x.Reserved.Micros != q.Proposal.Maximum.Micros {
			t.Fatal("unsettled gateway lost liability", x, err)
		}
	})
}

func TestModelCountOwnedCrashDoesNotRepeatPreflight(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	f := &modelWitness{}
	a := modelAdapter(t, s, f)
	ctx := context.Background()
	c := modelProtocolAdmission()
	// A process dies immediately after durable count claim, without recording a
	// successful dispatch CAS. No replacement may count or create on its behalf.
	if _, won, e := s.BeginModel(ctx, q, c); e != nil || !won {
		t.Fatal(won, e)
	}
	p, e := a.InvokeProgress(ctx, q)
	if e != nil || p.Progress.State != runtimewire.Unknown || len(f.operations) != 0 {
		t.Fatal(p, e, f.operations)
	}
}
func TestModelNoIDAccountingAttemptsAreFinite(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	f := &modelWitness{fail: "lost"}
	a := modelAdapter(t, s, f)
	ctx := context.Background()
	if _, e := a.InvokeProgress(ctx, q); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 17; i++ {
		if _, e := s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET next_at=now()`); e != nil {
			t.Fatal(e)
		}
		e := s.DrainModelAccounting(ctx)
		if i < 16 && !errors.Is(e, runtimewire.ErrUnknown) {
			t.Fatal(i, e)
		}
		if i == 16 && !errors.Is(e, core.ErrNotFound) {
			t.Fatal(i, e)
		}
	}
	if len(f.operations) != 2 {
		t.Fatal("accounting recreated", f.operations)
	}
	x, readErr := s.Get(ctx, q.Scope)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if x.Reserved.Micros != 100000 {
		t.Fatal(x)
	}
}

type modelIDFault struct {
	integration.Ledger
	commit bool
	calls  *atomic.Int32
}

func (f modelIDFault) BindModelID(ctx context.Context, q runtimewire.GatewayRequest, digest, id string) error {
	if f.calls != nil {
		f.calls.Add(1)
	}
	if f.commit {
		if e := f.Ledger.BindModelID(ctx, q, digest, id); e != nil {
			return e
		}
	}
	return errors.New("injected process loss at ID persistence")
}

// Fault: lose the process before or after committing the response/generation ID.
// Witness: fault call count, adapter requests, durable ID and SQL holds.
// Verdict: retries never recreate; no ID stays unknown. A saved OpenRouter ID
// remains running because that provider cannot replay the lost response text.
func TestModelResponseIDPersistenceCrashNeverRecreates(t *testing.T) {
	eachModelAdapter(t, func(t *testing.T, m *modelScenario) {
		for _, committed := range []bool{false, true} {
			t.Run(fmt.Sprint(committed), func(t *testing.T) {
				// Each fault case needs its own operation and transport record.
				m := &modelScenario{openrouter: m.openrouter, fixture: &modelWitness{}, wire: &routerHTTP{closed: make(chan struct{})}}
				s, _ := database(t)
				ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				q := routerDeadline(t, s, modelRequest(t, s), 1500*time.Millisecond)
				normal := m.adapter(t, s, s)
				calls := new(atomic.Int32)
				broken := m.adapter(t, s, modelIDFault{Ledger: s, commit: committed, calls: calls})
				first, e := broken.InvokeProgress(ctx, q)
				if !m.openrouter && e == nil {
					t.Fatal("fault not exercised")
				}
				if m.openrouter && (e != nil || first.Progress.State == runtimewire.Completed) {
					t.Fatal("stream persistence fault was not retained", first, e)
				}
				if calls.Load() == 0 {
					t.Fatal("ID persistence fault was not reached")
				}
				if _, e = normal.InvokeProgress(ctx, q); e != nil {
					t.Fatal(e)
				}
				p, e := normal.LookupProgress(ctx, q)
				if e != nil {
					t.Fatal(e)
				}
				want := runtimewire.Unknown
				operations := []string{"count", "create"}
				if committed {
					want = runtimewire.Completed
					operations = append(operations, "lookup")
					if m.openrouter {
						want = runtimewire.Running
						operations = operations[:2]
					}
				}
				if p.Progress.State != want || m.seen() != m.want(operations...) {
					t.Fatal(p, m.seen())
				}
				if m.openrouter {
					select {
					case <-m.wire.closed:
					case <-ctx.Done():
						t.Fatal("faulted stream did not stop at useful deadline", ctx.Err())
					}
				}
				w := routerWitness(t, s)
				id, state, held, used := "", "dispatched", int64(20990), int64(0)
				if m.openrouter {
					held = 3890
				}
				if committed {
					id = "resp_original"
					if m.openrouter {
						id = "gen-1"
					} else {
						state, held, used = "terminal", 10, 467
					}
				}
				if w.ProviderID != id || w.State != state || w.HeldMicros != held || w.Used != used {
					t.Fatalf("ID/hold witness: %+v", w)
				}
				if x, e := s.Get(ctx, q.Scope); e != nil || x.Reserved.Micros != q.Proposal.Maximum.Micros {
					t.Fatal("uncertain gateway liability released", x, e)
				}
			})
		}
	})
}

func TestModelNoCallRejectionLostReplyHasAccountingRecovery(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	ctx := context.Background()
	q.Proposal.Maximum.Micros = 10
	raw, _ := json.Marshal(q)
	if _, e := s.pool.Exec(ctx, `UPDATE gateway_attempts SET request=$1`, raw); e != nil {
		t.Fatal(e)
	}
	if _, e := s.pool.Exec(ctx, `UPDATE effects SET maximum_micros=10; UPDATE experiments SET reserved_micros=10`); e != nil {
		t.Fatal(e)
	}
	f := &modelWitness{}
	a := modelAdapter(t, s, f)
	if p, e := a.InvokeProgress(ctx, q); e != nil || p.Progress.State != runtimewire.Completed {
		t.Fatal(p, e)
	}
	// Lose the local terminal reply before the gateway worker settles it.
	tag, e := s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET next_at=now()`)
	if e != nil || tag.RowsAffected() != 1 {
		t.Fatal("lost local reply has no recovery claim", tag, e)
	}
	if e = s.DrainModelAccounting(ctx); e != nil {
		t.Fatal(e)
	}
	x, readErr := s.Get(ctx, q.Scope)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if x.Reserved != (core.Budget{}) || x.Used != (core.Budget{}) || len(f.operations) != 0 {
		t.Fatal(x, f.operations)
	}
}
func TestModelRetainsAuditableCredentialFreeConfiguration(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	a := routerAdapter(t, s, &routerHTTP{})
	if _, e := a.InvokeProgress(context.Background(), q); e != nil {
		t.Fatal(e)
	}
	var raw []byte
	var digest string
	if e := s.pool.QueryRow(context.Background(), `SELECT configuration,config_digest FROM model_operations`).Scan(&raw, &digest); e != nil {
		t.Fatal(e)
	}
	if program.Digest(raw) != digest || bytes.Contains(raw, []byte("test-fixture-only")) {
		t.Fatal("configuration not bound or credential persisted")
	}
	var cfg router.Config
	if e := json.Unmarshal(raw, &cfg); e != nil {
		t.Fatal(e)
	}
	if cfg.Model != "qwen/qwen3.8-27b" || cfg.Revision != "prices-2026-11-13" || cfg.Prices.Input != 150000 || cfg.Prices.Output != 1880000 || cfg.Credential != "" {
		t.Fatal(cfg)
	}
}
