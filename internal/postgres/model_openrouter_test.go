package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	router "github.com/eren23/runtime-orchestrator/internal/integration/openrouter"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

const routerUsage = `"usage":{"prompt_tokens":100,"completion_tokens":30,"total_tokens":130,"cost":0.000467,"completion_tokens_details":{"reasoning_tokens":5}}`

func routerStream(text, finish, usage string) string {
	encoded, _ := json.Marshal(text)
	return ": OPENROUTER PROCESSING\n\n" +
		`data: {"id":"gen-1","choices":[{"index":0,"delta":{"role":"assistant","content":` + string(encoded) + `},"finish_reason":null}]}` + "\n\n" +
		`data: {"id":"gen-1","choices":[{"index":0,"delta":{"content":""},"finish_reason":"` + finish + `"}],` + usage + `}` + "\n\n" +
		"data: [DONE]\n\n"
}

// routerHTTP is OpenRouter as the adapter sees it. It records each request.
type routerHTTP struct {
	mu           sync.Mutex
	requests     []string
	bodies       []string
	fail         string        // "lost", or a status code of the POST
	noID         bool          // the POST reply has no generation ID header
	stream       string        // the POST body. Default: one completed reply.
	cut          bool          // the stream stops after its first event
	hold         chan struct{} // when set, the stream waits here before its first byte
	firstRead    func()        // runs before the first body byte is given to the adapter
	closed       chan struct{} // closed when the adapter ends the POST
	lookup       string        // the GET body. Default: the generation with a cost of 312 micro-USD.
	lookupStatus int
}

type routerBody struct {
	f    *routerHTTP
	ctx  context.Context
	r    io.Reader
	once sync.Once
}

func (b *routerBody) Read(p []byte) (int, error) {
	b.once.Do(func() {
		if b.f.firstRead != nil {
			b.f.firstRead()
		}
	})
	if b.f.hold != nil {
		select {
		case <-b.f.hold:
		case <-b.ctx.Done():
			return 0, b.ctx.Err()
		}
	}
	n, e := b.r.Read(p)
	if e == io.EOF && b.f.cut {
		e = io.ErrUnexpectedEOF
	}
	return n, e
}
func (b *routerBody) Close() error {
	if b.f.closed != nil {
		b.f.mu.Lock()
		select {
		case <-b.f.closed:
		default:
			close(b.f.closed)
		}
		b.f.mu.Unlock()
	}
	return nil
}

func (f *routerHTTP) RoundTrip(r *http.Request) (*http.Response, error) {
	var raw []byte
	if r.Body != nil {
		raw, _ = io.ReadAll(r.Body)
	}
	f.mu.Lock()
	f.requests = append(f.requests, r.Method+" "+r.URL.RequestURI())
	f.bodies = append(f.bodies, string(raw))
	f.mu.Unlock()
	if r.URL.Scheme != "https" || r.URL.Host != "openrouter.ai" || r.Header.Get("Authorization") != "Bearer test-fixture-only" || r.Header.Get("X-Untrusted") != "" || r.Header.Get("HTTP-Referer") != "" {
		return nil, fmt.Errorf("unsafe request boundary")
	}
	reply := func(code int, header http.Header, body string) (*http.Response, error) {
		return &http.Response{StatusCode: code, Header: header, Body: &routerBody{f: f, ctx: r.Context(), r: strings.NewReader(body)}, Request: r}, nil
	}
	if r.Method == "GET" {
		code, body := f.lookupStatus, f.lookup
		if code == 0 {
			code = 200
		}
		if body == "" {
			body = `{"data":{"id":"gen-1","total_cost":0.000312,"native_tokens_prompt":100,"native_tokens_completion":20,"native_tokens_reasoning":null,"cancelled":false,"finish_reason":"stop","model":"qwen/qwen3.8-27b","provider_name":"Novita"}}`
		}
		return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body)), Request: r}, nil
	}
	header := http.Header{"Content-Type": []string{"text/event-stream"}}
	if !f.noID {
		header.Set("X-Generation-Id", "gen-1")
	}
	switch f.fail {
	case "":
	case "lost":
		return nil, errors.New("lost reply")
	default:
		var code int
		fmt.Sscan(f.fail, &code)
		return reply(code, header, `{"error":{"code":`+f.fail+`,"message":"fixture"}}`)
	}
	body := f.stream
	if body == "" {
		body = routerStream("answer", "stop", routerUsage)
	}
	if f.cut { // the stream ends after its first data event
		first := strings.Index(body, "\n\ndata: ") + 2
		body = body[:first+strings.Index(body[first:], "\n\n")+2]
	}
	return reply(200, header, body)
}
func (f *routerHTTP) seen() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return strings.Join(f.requests, ",")
}

func routerConfig() router.Config {
	return router.Config{Model: "qwen/qwen3.8-27b", Revision: "prices-2026-11-13", Credential: "test-fixture-only", Provider: "novita", Reasoning: "none", Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 320000}, Prices: router.Prices{Input: 150000, Output: 1880000}, MaxOutputTokens: 2048, UsefulSeconds: 60}
}
func routerAdapterWith(t *testing.T, s *Store, ledger integration.Ledger, f *routerHTTP, c router.Config) *router.Adapter {
	t.Helper()
	a, e := router.New(c, ledger, f)
	if e != nil {
		t.Fatal(e)
	}
	binding, e := c.Binding()
	if e != nil {
		t.Fatal(e)
	}
	if e = s.ConfigureGateways(context.Background(), []runtimewire.GatewayConfig{{ID: "model", Revision: "r1", Organizations: []string{"org"}, Maximum: core.Budget{Tokens: 10000, Micros: 100000}, ProgressVersion: 1, DeadlineSeconds: 60, ConfigurationDigest: binding.Digest, Transport: a, Reconcile: true}}); e != nil {
		t.Fatal(e)
	}
	return a
}
func routerAdapter(t *testing.T, s *Store, f *routerHTTP) *router.Adapter {
	return routerAdapterWith(t, s, s, f, routerConfig())
}

// routerDeadline gives the request a short useful deadline, as the dispatch seam would.
func routerDeadline(t *testing.T, s *Store, q runtimewire.GatewayRequest, after time.Duration) runtimewire.GatewayRequest {
	t.Helper()
	deadline := time.Now().UTC().Add(after)
	q.Deadline = &deadline
	raw, _ := json.Marshal(q)
	if _, e := s.pool.Exec(context.Background(), `UPDATE gateway_attempts SET request=$1`, raw); e != nil {
		t.Fatal(e)
	}
	return q
}

// routerLedger reads the independent SQL witnesses of one operation.
type routerLedger struct {
	State, ProviderID, Disposition          string
	Input, Output, Money, Effects, Unknown  int64
	HeldInput, HeldOutput, HeldMicros, Used int64
}

func routerWitness(t *testing.T, s *Store) (w routerLedger) {
	t.Helper()
	ctx := context.Background()
	if e := s.pool.QueryRow(ctx, `SELECT state,provider_id,coalesce(convert_from(terminal,'UTF8')::jsonb->>'Disposition',''),input_reserved,output_reserved,money_reserved FROM model_operations`).Scan(&w.State, &w.ProviderID, &w.Disposition, &w.Input, &w.Output, &w.Money); e != nil {
		t.Fatal(e)
	}
	if e := s.pool.QueryRow(ctx, `SELECT held_input,held_output,held_micros,used_micros FROM model_run_usage`).Scan(&w.HeldInput, &w.HeldOutput, &w.HeldMicros, &w.Used); e != nil {
		t.Fatal(e)
	}
	if e := s.pool.QueryRow(ctx, `SELECT count(*),count(*) FILTER (WHERE state='unknown') FROM effects`).Scan(&w.Effects, &w.Unknown); e != nil {
		t.Fatal(e)
	}
	return w
}

// Intent: one agent action causes exactly one fixed request to OpenRouter.
// Fault: an ambient key variable, and a replay of the same action.
// (TestDefaultClientHasNoProxyAndNoRedirect is the witness for a proxy variable.)
// Witness: the bytes that the HTTP transport received.
// Verdict: one POST with the reviewed body. The replay returns the stored result.
func TestOpenRouterSendsOnePinnedRequest(t *testing.T) {
	t.Setenv("OPENROUTER_API_KEY", "ambient-must-not-leak")
	t.Setenv("OPENAI_API_KEY", "ambient-must-not-leak")
	t.Setenv("HTTPS_PROXY", "http://untrusted.invalid:3128")
	s, _ := database(t)
	q := modelRequest(t, s)
	f := &routerHTTP{}
	a := routerAdapter(t, s, f)
	p, e := a.InvokeProgress(context.Background(), q)
	if e != nil || p.Progress.State != runtimewire.Completed {
		t.Fatal(p, e)
	}
	again, e := a.InvokeProgress(context.Background(), q)
	if e != nil || again.Result.ResponseDigest != p.Result.ResponseDigest {
		t.Fatal(again, e)
	}
	if f.seen() != "POST /api/v1/chat/completions" {
		t.Fatal(f.seen())
	}
	want := `{"model":"qwen/qwen3.8-27b","messages":[{"role":"user","content":"hello"}],"stream":true,"max_tokens":2048,"reasoning":{"effort":"none"},"provider":{"order":["novita"],"allow_fallbacks":false,"require_parameters":true,"data_collection":"deny","max_price":{"prompt":0.15,"completion":1.88}}}`
	if f.bodies[0] != want {
		t.Fatalf("request\n got %s\nwant %s", f.bodies[0], want)
	}
}

// Intent: a reply that is lost after it starts can still be found and paid.
// Fault: none. Witness: the ledger row at the moment the adapter asks for the first body byte.
// Verdict: the row already has the generation ID.
func TestOpenRouterKeepsTheGenerationIDBeforeItReadsTheBody(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	var atFirstByte string
	f := &routerHTTP{}
	f.firstRead = func() {
		_ = s.pool.QueryRow(context.Background(), `SELECT provider_id FROM model_operations`).Scan(&atFirstByte)
	}
	a := routerAdapter(t, s, f)
	if p, e := a.InvokeProgress(context.Background(), q); e != nil || p.Progress.State != runtimewire.Completed {
		t.Fatal(p, e)
	}
	if atFirstByte != "gen-1" {
		t.Fatalf("generation ID at the first body byte: %q", atFirstByte)
	}
}

// Intent: a complete reply costs what OpenRouter reports, and nothing stays reserved.
// Fault: none. Witness: the ledger tables and the budget of the run.
// Verdict: the cost is settled, no hold and no count effect remain.
// TestOpenRouterSettledRunClosesForRetention runs the retention close itself.
func TestOpenRouterSettlesTheReportedCostAndLeavesNoLiability(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	ctx := context.Background()
	a := routerAdapter(t, s, &routerHTTP{})
	p, e := a.InvokeProgress(ctx, q)
	if e != nil || p.Progress.State != runtimewire.Completed || p.Result.Usage.Tokens != 130 || p.Result.Usage.Micros != 467 || string(p.Result.Response) != `{"disposition":"completed","text":"answer"}` {
		t.Fatal(p, string(p.Result.Response), e)
	}
	looked, e := a.LookupProgress(ctx, q)
	if e != nil || looked.Result.ResponseDigest != p.Result.ResponseDigest {
		t.Fatal(looked, e)
	}
	if e = s.Settle(ctx, q.Scope, q.Key, core.Succeeded, p.Result.Usage); e != nil {
		t.Fatal(e)
	}
	x, e := s.Get(ctx, q.Scope)
	if e != nil || x.Reserved != (core.Budget{}) || x.Used.Micros != 467 || x.Used.Tokens != 130 {
		t.Fatal(x, e)
	}
	w := routerWitness(t, s)
	if w.State != "terminal" || w.Disposition != "completed" || w.HeldInput != 0 || w.HeldOutput != 0 || w.HeldMicros != 0 || w.Used != 467 || w.Effects != 1 || w.Unknown != 0 {
		t.Fatalf("%+v", w)
	}
}

// Intent: with no generation ID the outcome is unknown, so the money stays reserved
// and the request is never sent a second time.
// Fault: a lost reply and each refusal status, then more calls and 17 maintenance passes.
// Witness: the request record and the ledger tables.
// Verdict: one POST, no lookup, the full reservation still held.
func TestOpenRouterNoGenerationIDHoldsAndNeverRepeats(t *testing.T) {
	for _, fail := range []string{"lost", "402", "429", "500", "503"} {
		t.Run(fail, func(t *testing.T) {
			s, _ := database(t)
			q := routerDeadline(t, s, modelRequest(t, s), 900*time.Millisecond)
			ctx := context.Background()
			f := &routerHTTP{fail: fail, noID: true}
			a := routerAdapter(t, s, f)
			for i := 0; i < 3; i++ {
				if p, e := a.InvokeProgress(ctx, q); e != nil || p.Progress.State != runtimewire.Unknown {
					t.Fatal(p, e)
				}
			}
			if p, e := a.LookupProgress(ctx, q); e != nil || p.Progress.State != runtimewire.Unknown {
				t.Fatal(p, e)
			}
			// The maintenance passes come after the deadline, when a lookup is permitted.
			time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
			for i := 0; i < 17; i++ {
				if _, e := s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET next_at=now()`); e != nil {
					t.Fatal(e)
				}
				e := s.DrainModelAccounting(ctx)
				if i < 16 && !errors.Is(e, runtimewire.ErrUnknown) || i == 16 && !errors.Is(e, core.ErrNotFound) {
					t.Fatal(i, e)
				}
			}
			if f.seen() != "POST /api/v1/chat/completions" {
				t.Fatal(f.seen())
			}
			// The reservation is the byte bound of "hello" plus 256 tokens, 2,048 output
			// tokens, and both at the maximum price: ceil((261*150000+2048*1880000)/1e6).
			w := routerWitness(t, s)
			if w.State != "dispatched" || w.ProviderID != "" || w.Input != 261 || w.Output != 2048 || w.Money != 3890 || w.HeldMicros != 3890 || w.Effects != 1 {
				t.Fatalf("%+v", w)
			}
			if x, e := s.Get(ctx, q.Scope); e != nil || x.Reserved.Micros != q.Proposal.Maximum.Micros {
				t.Fatal(x, e)
			}
		})
	}
}

// Intent: a request that cannot fit the limits of the run costs nothing.
// Fault: an input limit below the byte bound of the text. Witness: the request record.
// Verdict: the action ends as preflight_denied with zero requests and no hold.
func TestOpenRouterInputAboveTheLimitIsDeniedBeforeAnyRequest(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	f := &routerHTTP{}
	c := routerConfig()
	c.Limits.Input = 260
	a := routerAdapterWith(t, s, s, f, c)
	p, e := a.InvokeProgress(context.Background(), q)
	if e != nil || p.Progress.State != runtimewire.Completed || string(p.Result.Response) != `{"disposition":"preflight_denied"}` {
		t.Fatal(p, string(p.Result.Response), e)
	}
	w := routerWitness(t, s)
	if f.seen() != "" || w.State != "terminal" || w.HeldMicros != 0 || w.Used != 0 {
		t.Fatal(f.seen(), fmt.Sprintf("%+v", w))
	}
}

// Intent: a reply that is lost after its generation ID costs what OpenRouter charged,
// and the agent hears that the reply is lost.
// Fault: the stream stops after its first event, or the POST fails with an ID.
// Witness: the maintenance pass after the deadline, the ledger and the inbox.
// Verdict: one lookup settles the cost as reply_lost. The recipient gets that disposition one time.
func TestOpenRouterLostReplyIsSettledByOneLookup(t *testing.T) {
	for name, f := range map[string]*routerHTTP{"stream stops": {cut: true}, "refusal with an ID": {fail: "502"}} {
		t.Run(name, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			// The first observation waits for the stream only while it has more than 500 ms left.
			q := routerDeadline(t, s, modelRequest(t, s), 900*time.Millisecond)
			a := routerAdapter(t, s, f)
			if p, e := a.InvokeProgress(ctx, q); e != nil || p.Progress.State != runtimewire.Running {
				t.Fatal(p, e)
			}
			if _, e := a.ReconcileAccounting(ctx, q, false); !errors.Is(e, runtimewire.ErrUnknown) || f.seen() != "POST /api/v1/chat/completions" {
				t.Fatal("lookup before the deadline", e, f.seen())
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
			x, e := s.Get(ctx, q.Scope)
			w := routerWitness(t, s)
			if e != nil || state != "delivered" || reason != "reply_lost" || inbox != 1 || x.Used.Micros != 312 || x.Reserved != (core.Budget{}) || w.Disposition != "reply_lost" || w.Used != 312 || w.HeldMicros != 0 {
				t.Fatal(state, reason, inbox, x, e, fmt.Sprintf("%+v", w))
			}
			if f.seen() != "POST /api/v1/chat/completions,GET /api/v1/generation?id=gen-1" {
				t.Fatal(f.seen())
			}
			if e := s.DrainModelAccounting(ctx); !errors.Is(e, core.ErrNotFound) {
				t.Fatal(e)
			}
		})
	}
}

// Intent: the lookup settles only what OpenRouter states for the same generation.
// Fault: each lookup answer. Witness: the maintenance pass and the ledger.
// Verdict: the table below.
func TestOpenRouterLookupAnswers(t *testing.T) {
	cases := []struct {
		name, body string
		status     int
		want       error
		used       int64
	}{
		{"not found", `{"error":{"code":404,"message":"not found"}}`, 404, runtimewire.ErrUnknown, 0},
		{"server error", `{"error":{"code":500}}`, 500, runtimewire.ErrUnknown, 0},
		{"no cost", `{"data":{"id":"gen-1","total_cost":null,"native_tokens_prompt":100,"native_tokens_completion":20,"finish_reason":"stop"}}`, 200, runtimewire.ErrUnknown, 0},
		{"other generation", `{"data":{"id":"gen-2","total_cost":0.000312}}`, 200, core.ErrConflict, 0},
		{"cancelled with a cost", `{"data":{"id":"gen-1","total_cost":0.00009,"native_tokens_prompt":100,"native_tokens_completion":3,"cancelled":true}}`, 200, nil, 90},
		{"cost above the reservation", `{"data":{"id":"gen-1","total_cost":0.003891,"native_tokens_prompt":100,"native_tokens_completion":3,"finish_reason":"stop"}}`, 200, core.ErrExhausted, 0},
		// A record with no finish reason that is not cancelled can still change. Its cost is not final.
		{"not final, cost zero", `{"data":{"id":"gen-1","total_cost":0,"native_tokens_prompt":0,"native_tokens_completion":0,"finish_reason":null,"cancelled":false}}`, 200, runtimewire.ErrUnknown, 0},
		{"not final, a part of the cost", `{"data":{"id":"gen-1","total_cost":0.0001,"native_tokens_prompt":100,"native_tokens_completion":3,"finish_reason":null,"cancelled":null}}`, 200, runtimewire.ErrUnknown, 0},
		// A token count that is not there is unknown. It is not zero.
		{"no token counts", `{"data":{"id":"gen-1","total_cost":0.000312,"native_tokens_prompt":null,"native_tokens_completion":null,"finish_reason":"stop"}}`, 200, runtimewire.ErrUnknown, 0},
		{"negative reasoning count", `{"data":{"id":"gen-1","total_cost":0.000312,"native_tokens_prompt":100,"native_tokens_completion":20,"native_tokens_reasoning":-1,"finish_reason":"stop"}}`, 200, runtimewire.ErrUnknown, 0},
		{"reasoning above the completion", `{"data":{"id":"gen-1","total_cost":0.000312,"native_tokens_prompt":100,"native_tokens_completion":20,"native_tokens_reasoning":21,"finish_reason":"stop"}}`, 200, runtimewire.ErrUnknown, 0},
		{"no data object", `{"error":{"code":404,"message":"not found"}}`, 200, runtimewire.ErrUnknown, 0},
		{"final, cost zero", `{"data":{"id":"gen-1","total_cost":0,"native_tokens_prompt":100,"native_tokens_completion":0,"finish_reason":"error","cancelled":false}}`, 200, nil, 0},
		// A reply that a provider key of the account paid has a cost outside of OpenRouter.
		{"paid by a provider key of the account", `{"data":{"id":"gen-1","total_cost":0.00002,"native_tokens_prompt":100,"native_tokens_completion":20,"finish_reason":"stop","is_byok":true}}`, 200, runtimewire.ErrUnknown, 0},
		{"final with no reasoning count", `{"data":{"id":"gen-1","total_cost":0.000312,"native_tokens_prompt":100,"native_tokens_completion":20,"native_tokens_reasoning":null,"finish_reason":"length"}}`, 200, nil, 312},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			q := routerDeadline(t, s, modelRequest(t, s), 600*time.Millisecond)
			f := &routerHTTP{cut: true, lookup: c.body, lookupStatus: c.status}
			a := routerAdapter(t, s, f)
			if _, e := a.InvokeProgress(ctx, q); e != nil {
				t.Fatal(e)
			}
			time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
			e := s.DrainModelAccounting(ctx)
			w := routerWitness(t, s)
			if !errors.Is(e, c.want) || c.want == nil && e != nil || w.Used != c.used || (c.want != nil) != (w.HeldMicros == 3890) {
				t.Fatal(e, fmt.Sprintf("%+v", w))
			}
		})
	}
}

// Intent: the lookup settles the final cost of a lost reply, never an earlier value.
// Fault: the first lookup shows a record that is not final, with a part of the cost.
// Witness: two maintenance passes and the ledger.
// Verdict: the first pass changes nothing. The second pass settles the final cost.
func TestOpenRouterLookupWaitsForTheFinalCost(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	q := routerDeadline(t, s, modelRequest(t, s), 600*time.Millisecond)
	f := &routerHTTP{cut: true, lookup: `{"data":{"id":"gen-1","total_cost":0.0001,"native_tokens_prompt":100,"native_tokens_completion":3,"finish_reason":null,"cancelled":false}}`}
	a := routerAdapter(t, s, f)
	if _, e := a.InvokeProgress(ctx, q); e != nil {
		t.Fatal(e)
	}
	time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
	if e := s.DrainModelAccounting(ctx); !errors.Is(e, runtimewire.ErrUnknown) {
		t.Fatal("a record that is not final settled:", e)
	}
	if w := routerWitness(t, s); w.State != "dispatched" || w.Used != 0 || w.HeldMicros != 3890 {
		t.Fatalf("%+v", w)
	}
	f.mu.Lock()
	f.lookup = `{"data":{"id":"gen-1","total_cost":0.000467,"native_tokens_prompt":100,"native_tokens_completion":30,"finish_reason":"stop","cancelled":false}}`
	f.mu.Unlock()
	if _, e := s.pool.Exec(ctx, `UPDATE model_reconcile_schedule SET next_at=now()`); e != nil {
		t.Fatal(e)
	}
	if e := s.DrainModelAccounting(ctx); e != nil {
		t.Fatal(e)
	}
	if w := routerWitness(t, s); w.Disposition != "reply_lost" || w.Used != 467 || w.HeldMicros != 0 {
		t.Fatalf("%+v", w)
	}
}

// Intent: a settled OpenRouter call leaves nothing that keeps its run open.
// Fault: none. Witness: the maintenance pass after the deadline, then the commands of a
// normal end: cancel, the end of the agent activation, close for retention.
// Verdict: the close succeeds. The same close fails for a call with a count allowance
// (TestModelCountUncertaintyBlocksRetention).
func TestOpenRouterSettledRunClosesForRetention(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	q := routerDeadline(t, s, modelRequest(t, s), 1500*time.Millisecond)
	a := routerAdapter(t, s, &routerHTTP{})
	if p, e := a.InvokeProgress(ctx, q); e != nil || p.Progress.State != runtimewire.Completed {
		t.Fatal(p, e)
	}
	time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
	if e := s.DrainModelAccounting(ctx); e != nil {
		t.Fatal(e)
	}
	fenceRetention(t, s, q.Scope)
	for ended := 0; ; ended++ { // The sender, and the agent that got the late event.
		claim, e := s.ClaimActivation(ctx, s.cell, s.generation, "test", time.Minute)
		if errors.Is(e, core.ErrNotFound) && ended > 0 {
			break
		}
		if e != nil {
			t.Fatal(e)
		}
		if e = s.AckActivation(ctx, claim); e != nil {
			t.Fatal(e)
		}
		if next, e := s.NextInput(ctx, claim.Activation); e != nil || !next.Closed {
			t.Fatal(next, e)
		}
	}
	if _, e := s.Accept(ctx, q.Scope, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal("a settled run did not close:", e)
	}
	if x, e := s.Get(ctx, q.Scope); e != nil || x.Used.Micros != 467 || x.Reserved != (core.Budget{}) {
		t.Fatal(x, e)
	}
}

// routerStall fails the first write of each kind one time, as a short database stall does.
// With an outage, each write also fails at once for that time after the first write.
type routerStall struct {
	integration.Ledger
	bind, complete *atomic.Int32
	outage         time.Duration
	start          *atomic.Int64
}

func (f routerStall) down() bool {
	if f.outage == 0 {
		return false
	}
	f.start.CompareAndSwap(0, time.Now().UnixNano())
	return time.Since(time.Unix(0, f.start.Load())) < f.outage
}
func (f routerStall) BindModelID(ctx context.Context, q runtimewire.GatewayRequest, digest, id string) error {
	if f.bind.Add(1) == 1 || f.down() {
		return errors.New("injected stall of the ID write")
	}
	return f.Ledger.BindModelID(ctx, q, digest, id)
}
func (f routerStall) CompleteModel(ctx context.Context, q runtimewire.GatewayRequest, digest string, terminal integration.Operation) error {
	if f.complete.Add(1) == 1 || f.down() {
		return errors.New("injected stall of the terminal write")
	}
	return f.Ledger.CompleteModel(ctx, q, digest, terminal)
}

// Intent: a database outage that is shorter than the stream does not lose a paid reply.
// Fault: each ledger write of the stream fails at once for 300 ms.
// Witness: the reply to the agent, the ledger and the request record.
// Verdict: the agent gets the reply, the cost is settled, and the adapter sent one POST.
func TestOpenRouterLedgerOutageShorterThanTheStream(t *testing.T) {
	s, _ := database(t)
	f := &routerHTTP{}
	stall := routerStall{Ledger: s, bind: new(atomic.Int32), complete: new(atomic.Int32), outage: 300 * time.Millisecond, start: new(atomic.Int64)}
	a := routerAdapterWith(t, s, stall, f, routerConfig())
	p, e := a.InvokeProgress(context.Background(), modelRequest(t, s))
	if e != nil || p.Progress.State != runtimewire.Completed || f.seen() != "POST /api/v1/chat/completions" {
		t.Fatal(p, e, f.seen())
	}
	if w := routerWitness(t, s); w.Used != 467 || w.HeldMicros != 0 || stall.bind.Load() < 2 {
		t.Fatalf("%+v %d", w, stall.bind.Load())
	}
}

// Intent: one ledger write that fails does not lose a paid reply. OpenRouter keeps no
// reply text, so the adapter cannot read the reply a second time.
// Fault: the first ID write and the first terminal write fail one time each.
// Witness: the reply to the agent, the ledger and the request record.
// Verdict: the agent gets the reply, the cost is settled, and the adapter sent one POST.
func TestOpenRouterLedgerWriteFailsOneTime(t *testing.T) {
	s, _ := database(t)
	f := &routerHTTP{}
	stall := routerStall{Ledger: s, bind: new(atomic.Int32), complete: new(atomic.Int32)}
	a := routerAdapterWith(t, s, stall, f, routerConfig())
	p, e := a.InvokeProgress(context.Background(), modelRequest(t, s))
	if e != nil || p.Progress.State != runtimewire.Completed || f.seen() != "POST /api/v1/chat/completions" {
		t.Fatal(p, e, f.seen())
	}
	if w := routerWitness(t, s); w.Used != 467 || w.HeldMicros != 0 || stall.bind.Load() != 2 || stall.complete.Load() != 2 {
		t.Fatalf("%+v %d %d", w, stall.bind.Load(), stall.complete.Load())
	}
}

type routerIDFault struct {
	integration.Ledger
	commit bool
}

func (f routerIDFault) BindModelID(ctx context.Context, q runtimewire.GatewayRequest, digest, id string) error {
	if f.commit {
		if e := f.Ledger.BindModelID(ctx, q, digest, id); e != nil {
			return e
		}
	}
	return errors.New("injected process loss at ID persistence")
}

// Intent: a failure to save the generation ID never causes a second paid request.
// Fault: the ID write fails before or after its commit. Witness: the request record.
// Verdict: one POST. A later call only observes: unknown with no ID, running with the ID.
func TestOpenRouterIDWriteFailureNeverRepeats(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprint(committed), func(t *testing.T) {
			s, _ := database(t)
			q := modelRequest(t, s)
			ctx := context.Background()
			f := &routerHTTP{}
			normal := routerAdapter(t, s, f)
			broken, e := router.New(routerConfig(), routerIDFault{Ledger: s, commit: committed}, f)
			if e != nil {
				t.Fatal(e)
			}
			want := runtimewire.Unknown
			if committed {
				want = runtimewire.Running
			}
			for _, a := range []*router.Adapter{broken, normal, normal} {
				if p, e := a.InvokeProgress(ctx, q); e != nil || p.Progress.State != want {
					t.Fatal(p, e)
				}
			}
			if p, e := normal.LookupProgress(ctx, q); e != nil || p.Progress.State != want || f.seen() != "POST /api/v1/chat/completions" {
				t.Fatal(p, e, f.seen())
			}
		})
	}
}

// Intent: a reply above its size or reservation limit never releases the hold.
// Fault: the cost, tokens or stream body exceeds its limit.
// Witness: the ledger tables. Verdict: the operation is not terminal and the hold stays.
func TestOpenRouterOverrunStaysHeld(t *testing.T) {
	for name, stream := range map[string]string{
		"cost":              routerStream("answer", "stop", `"usage":{"prompt_tokens":100,"completion_tokens":30,"cost":0.003891}`),
		"output":            routerStream("answer", "stop", `"usage":{"prompt_tokens":100,"completion_tokens":2049,"cost":0.000467}`),
		"input":             routerStream("answer", "stop", `"usage":{"prompt_tokens":262,"completion_tokens":30,"cost":0.000467}`),
		"stream body limit": routerStream(strings.Repeat("x", 1<<20), "stop", routerUsage),
	} {
		t.Run(name, func(t *testing.T) {
			s, _ := database(t)
			q := modelRequest(t, s)
			a := routerAdapter(t, s, &routerHTTP{stream: stream})
			p, e := a.InvokeProgress(context.Background(), q)
			w := routerWitness(t, s)
			if e != nil || p.Progress.State != runtimewire.Running || w.State != "dispatched" || w.ProviderID != "gen-1" || w.HeldMicros != 3890 || w.Used != 0 {
				t.Fatal(p, e, fmt.Sprintf("%+v", w))
			}
		})
	}
}

type routerSlowBind struct {
	integration.Ledger
	entered chan struct{}
}

func (f routerSlowBind) BindModelID(ctx context.Context, q runtimewire.GatewayRequest, digest, id string) error {
	select {
	case f.entered <- struct{}{}:
	default:
	}
	time.Sleep(500 * time.Millisecond)
	return f.Ledger.BindModelID(ctx, q, digest, id)
}

// Intent: saving the generation ID cannot extend the useful invocation deadline.
// Fault: the ID write stalls for 500 ms. Witness: the return time, SQL and the POST.
// Verdict: unknown within the deadline plus 100 ms, with the full hold intact.
func TestOpenRouterInvokeDeadlineIncludesLedgerPersistence(t *testing.T) {
	s, _ := database(t)
	q := modelRequest(t, s)
	f := &routerHTTP{closed: make(chan struct{})}
	stall := routerSlowBind{Ledger: s, entered: make(chan struct{}, 1)}
	a := routerAdapterWith(t, s, stall, f, routerConfig())
	q = routerDeadline(t, s, q, 300*time.Millisecond)
	var p runtimewire.GatewayProgress
	var e error
	var returned time.Time
	done := make(chan struct{})
	go func() {
		defer close(done)
		p, e = a.InvokeProgress(context.Background(), q)
		returned = time.Now()
	}()
	t.Cleanup(func() {
		for _, ch := range []<-chan struct{}{done, f.closed} {
			select {
			case <-ch:
			case <-time.After(2 * time.Second):
				t.Error("the invocation or stream did not stop")
			}
		}
	})
	limit := time.NewTimer(time.Until(*q.Deadline) + 100*time.Millisecond)
	defer limit.Stop()
	select {
	case <-stall.entered:
	case <-limit.C:
		t.Fatal("the ID write never reached the stall")
	}
	select {
	case <-done:
	case <-limit.C:
		t.Fatal("the invocation waited past its deadline for the ID write")
	}
	if e != nil || p.Progress.State != runtimewire.Unknown || returned.After(q.Deadline.Add(100*time.Millisecond)) {
		t.Fatal(p, e, "returned", returned.Sub(*q.Deadline), "after the deadline")
	}
	if w := routerWitness(t, s); w.State != "dispatched" || w.ProviderID != "" || w.HeldMicros != 3890 || w.Used != 0 || f.seen() != "POST /api/v1/chat/completions" {
		t.Fatal(fmt.Sprintf("%+v", w), f.seen())
	}
}

// Intent: one observation is short, and the adapter stops a reply that is too slow to be useful.
// Fault: a stream that sends nothing. Witness: the time of the first observation and the
// moment the adapter ends the POST. Verdict: running inside one second, closed at the deadline.
func TestOpenRouterSlowStreamReturnsRunningAndStopsAtTheDeadline(t *testing.T) {
	s, _ := database(t)
	q := routerDeadline(t, s, modelRequest(t, s), 900*time.Millisecond)
	f := &routerHTTP{hold: make(chan struct{}), closed: make(chan struct{})}
	a := routerAdapter(t, s, f)
	ctx, stop := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer stop()
	start := time.Now()
	p, e := a.InvokeProgress(ctx, q)
	if e != nil || p.Progress.State != runtimewire.Running || time.Since(start) > 700*time.Millisecond {
		t.Fatal(p, e, time.Since(start))
	}
	select {
	case <-f.closed:
		// The margin is for the race detector on a shared CI runner.
		if late := time.Since(*q.Deadline); late < 0 || late > 500*time.Millisecond {
			t.Fatal("the adapter stopped the stream at the wrong time:", late, "after the deadline")
		}
	case <-time.After(time.Until(*q.Deadline) + 500*time.Millisecond):
		t.Fatal("the adapter did not stop the stream at the deadline")
	}
}

// Intent: two control processes that get the same action send one paid request.
// Fault: both call at the same time. Witness: the request record.
// Verdict: one POST, and both see the same completed result.
func TestOpenRouterConcurrentAdaptersSendOnePost(t *testing.T) {
	s, dsn := database(t)
	q := modelRequest(t, s)
	ctx := context.Background()
	other, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, other)
	defer other.Close()
	f := &routerHTTP{}
	one, two := routerAdapter(t, s, f), routerAdapter(t, other, f)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, a := range []*router.Adapter{one, two} {
		wg.Add(1)
		go func(a *router.Adapter) { defer wg.Done(); _, e := a.InvokeProgress(ctx, q); errs <- e }(a)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	p, e := one.LookupProgress(ctx, q)
	if e != nil || p.Progress.State != runtimewire.Completed || f.seen() != "POST /api/v1/chat/completions" {
		t.Fatal(p, e, f.seen())
	}
}
