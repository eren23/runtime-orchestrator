// Package openrouter binds the provider-neutral ledger to one streamed chat
// completion of OpenRouter. It is available only to trusted connector startup,
// never to untrusted programs. It uses the standard library only.
//
// OpenRouter is stateless: it has no token count call, no stored reply and no
// cancel by ID. It gives the charged cost on each reply and a cost lookup by
// generation ID. The adapter therefore reserves an upper bound, keeps the
// generation ID before it reads the reply, and settles the reported cost.
package openrouter

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

const api = "https://openrouter.ai/api/v1"

// Prices are the maximum micro-USD for one million tokens. The reservation uses
// them, and each request sends them to OpenRouter as max_price.
type Prices struct{ Input, Output int64 }

// Config is the reviewed configuration of one gateway. Each value except the
// credential is part of the catalog digest.
type Config struct {
	Model, Revision string
	Credential      string `json:",omitempty"`
	Provider        string // the one upstream provider. OpenRouter may not use another.
	Reasoning       string // "none" or "low"
	JSON            bool   `json:",omitempty"` // ask for a JSON object as the reply
	Limits          integration.Limits
	Prices          Prices
	MaxOutputTokens int64
	UsefulSeconds   int
}

// slug accepts identifiers divided by exactly parts-1 slashes, with no variant.
func slug(s string, parts int) bool {
	names := strings.Split(s, "/")
	for _, name := range names {
		if !program.SafeID(name) || strings.ContainsAny(name, ": ") {
			return false
		}
	}
	return len(names) == parts
}
func (c Config) Validate() error {
	if !slug(c.Model, 2) || !program.SafeID(c.Revision) || !slug(c.Provider, 1) && !slug(c.Provider, 2) || c.Reasoning != "none" && c.Reasoning != "low" || !c.Limits.Valid() || c.MaxOutputTokens < 1 || c.MaxOutputTokens > 2048 || c.UsefulSeconds < 1 || c.UsefulSeconds > 60 {
		return core.ErrInvalid
	}
	for _, v := range []int64{c.Prices.Input, c.Prices.Output} {
		if v <= 0 || v > 1000000000 {
			return core.ErrInvalid
		}
	}
	return nil
}
func (c Config) public() []byte {
	c.Credential = ""
	raw, _ := json.Marshal(c)
	return raw
}
func (c Config) Binding() (integration.Binding, error) {
	if e := c.Validate(); e != nil {
		return integration.Binding{}, e
	}
	return integration.Binding{Digest: program.Digest(c.public()), UsefulTimeout: time.Duration(c.UsefulSeconds) * time.Second}, nil
}

// request is the complete request. The agent supplies only the text.
func (c Config) request(text string) []byte {
	usd := func(micros int64) string { return strconv.FormatFloat(float64(micros)/1e6, 'f', -1, 64) }
	model, _ := json.Marshal(c.Model)
	content, _ := json.Marshal(text)
	provider, _ := json.Marshal(c.Provider)
	format := ""
	if c.JSON {
		format = `"response_format":{"type":"json_object"},`
	}
	return []byte(fmt.Sprintf(`{"model":%s,"messages":[{"role":"user","content":%s}],"stream":true,"max_tokens":%d,"reasoning":{"effort":%q},%s"provider":{"order":[%s],"allow_fallbacks":false,"require_parameters":true,"data_collection":"deny","max_price":{"prompt":%s,"completion":%s}}}`,
		model, content, c.MaxOutputTokens, c.Reasoning, format, provider, usd(c.Prices.Input), usd(c.Prices.Output)))
}

type Adapter struct {
	cfg    Config
	digest string
	ledger integration.Ledger
	http   *http.Client
}

var _ runtimewire.GatewayProgressTransport = (*Adapter)(nil)
var _ integration.AccountingTransport = (*Adapter)(nil)

func New(c Config, ledger integration.Ledger, transport http.RoundTripper) (*Adapter, error) {
	binding, e := c.Binding()
	if e != nil {
		return nil, e
	}
	if ledger == nil || strings.TrimSpace(c.Credential) == "" || strings.ContainsAny(c.Credential, "\r\n") {
		return nil, core.ErrInvalid
	}
	if transport == nil {
		transport = &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}, MaxResponseHeaderBytes: 16384, Proxy: nil}
	}
	// No client timeout: each request has the deadline of its context. No retry exists.
	client := &http.Client{Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Adapter{cfg: c, digest: binding.Digest, ledger: ledger, http: client}, nil
}

// The count allowance is zero: OpenRouter has no count call to pay for.
func (a *Adapter) admission() integration.Admission {
	return integration.Admission{ConfigDigest: a.digest, Configuration: a.cfg.public(), Limits: a.cfg.Limits}
}
func (a *Adapter) do(ctx context.Context, method, target string, body io.Reader) (*http.Response, error) {
	req, e := http.NewRequestWithContext(ctx, method, target, body)
	if e != nil {
		return nil, e
	}
	req.Header.Set("Authorization", "Bearer "+a.cfg.Credential)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return a.http.Do(req)
}

func (a *Adapter) InvokeProgress(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	ctx, cancel := integration.Bound(ctx, q, true)
	defer cancel()
	text, e := integration.TextInput(q)
	if e != nil {
		if q.ProgressVersion != 1 || q.Deadline == nil || q.Proposal.Validate() != nil {
			return runtimewire.GatewayProgress{}, e
		}
		op, err := a.ledger.RejectModel(ctx, q, a.admission(), integration.Terminal(q, "", "rejected", "invalid_arguments", "", integration.Usage{}))
		return integration.Observe(q, op), err
	}
	op, won, e := a.ledger.BeginModel(ctx, q, a.admission())
	if e != nil {
		if errors.Is(e, core.ErrExhausted) || errors.Is(e, core.ErrDenied) {
			op, e = a.ledger.RejectModel(ctx, q, a.admission(), integration.Terminal(q, "", "rejected", "admission_denied", "", integration.Usage{}))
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
	// For a tokenizer that does not normalize the text, one token has one byte or
	// more. The byte count of the text plus 256 tokens for the chat template is
	// then an upper bound of the input tokens.
	input := int64(len(text)) + 256
	money, e := integration.Charge([2]int64{input, a.cfg.Prices.Input}, [2]int64{a.cfg.MaxOutputTokens, a.cfg.Prices.Output})
	if e != nil {
		return integration.Reject(ctx, a.ledger, q, a.digest, "preflight_invalid")
	}
	won, e = a.ledger.DispatchModel(ctx, q, a.admission(), input, a.cfg.MaxOutputTokens, money)
	if e != nil {
		if errors.Is(e, core.ErrDenied) || errors.Is(e, core.ErrExhausted) {
			return integration.Reject(ctx, a.ledger, q, a.digest, "preflight_denied")
		}
		return integration.Observe(q, op), e
	}
	if won {
		if e = a.ledger.FreshModelAuthority(ctx, q, op.AuthorityGeneration); e != nil {
			return runtimewire.GatewayProgress{}, e
		}
		// The stream outlives this observation. It ends at the deadline of the
		// request, and it writes only to the ledger. This call waits for it only
		// while the observation has time left.
		done := make(chan struct{})
		go func() { defer close(done); a.stream(context.WithoutCancel(ctx), q, text) }()
		deadline, _ := ctx.Deadline()
		wait := time.NewTimer(time.Until(deadline) - 500*time.Millisecond)
		select {
		case <-done:
		case <-wait.C:
		}
		wait.Stop()
	}
	op, e = a.ledger.ReadModel(ctx, q, a.digest)
	return integration.Observe(q, op), e
}

// stream sends the one paid request of an operation. Each failure leaves the
// operation as it is: unknown with no generation ID, or known by its ID for
// the lookup of ReconcileAccounting. Nothing here authorizes a second request.
func (a *Adapter) stream(ctx context.Context, q runtimewire.GatewayRequest, text string) {
	ctx, cancel := context.WithDeadline(ctx, *q.Deadline)
	defer cancel()
	resp, e := a.do(ctx, http.MethodPost, api+"/chat/completions", bytes.NewReader(a.cfg.request(text)))
	if e != nil {
		return
	}
	defer resp.Body.Close()
	id := resp.Header.Get("X-Generation-Id")
	if !program.SafeID(id) {
		return
	}
	// The ID is durable before one byte of the body is read.
	e = save(ctx, func(c context.Context) error { return a.ledger.BindModelID(c, q, a.digest, id) })
	if e != nil || resp.StatusCode != http.StatusOK {
		return
	}
	terminal, ok := read(q, id, io.LimitReader(resp.Body, 4<<20))
	if !ok {
		return
	}
	// A cost or a token count above the reservation is refused here, and the hold stays.
	_ = save(ctx, func(c context.Context) error { return a.ledger.CompleteModel(c, q, a.digest, terminal) })
}

// save runs one ledger write of the stream. It tries again each 200 ms while the
// stream has time, until the write succeeds or the ledger gives its answer.
// Each write is idempotent. OpenRouter keeps no reply text, so a database fault
// that is shorter than the stream must not lose a paid reply.
func save(ctx context.Context, write func(context.Context) error) error {
	for {
		c, stop := integration.FinishContext(ctx)
		e := write(c)
		stop()
		if e == nil || answered(e) {
			return e
		}
		select {
		case <-ctx.Done():
			return e
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// answered says that the ledger refused the write. Another try gets the same answer.
func answered(e error) bool {
	for _, answer := range []error{core.ErrInvalid, core.ErrConflict, core.ErrExhausted, core.ErrDenied, core.ErrNotFound, core.ErrPolicyChanged} {
		if errors.Is(e, answer) {
			return true
		}
	}
	return false
}

// A token count that is not there is unknown. It is not zero.
type usage struct {
	Prompt     *int64      `json:"prompt_tokens"`
	Completion *int64      `json:"completion_tokens"`
	Cost       json.Number `json:"cost"`
	BYOK       bool        `json:"is_byok"`
	Details    struct {
		Reasoning int64 `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
}

func present(raw json.RawMessage) bool { return len(raw) > 0 && string(raw) != "null" }

// read gives the terminal record of a complete stream. A stream is complete
// when it has a finish reason, a usage object with a cost and the two token
// counts, and the end marker. An error event, a malformed event, an event of
// another generation or an early end gives no record. A reply that a provider
// key of the account paid gives no record: its cost is not the cost of OpenRouter.
func read(q runtimewire.GatewayRequest, id string, body io.Reader) (integration.Operation, bool) {
	var none integration.Operation
	var text strings.Builder
	var finish string
	var raw json.RawMessage
	done := false
	lines := bufio.NewScanner(body)
	lines.Buffer(make([]byte, 0, 65536), 1<<20)
	for !done && lines.Scan() {
		data, ok := strings.CutPrefix(lines.Text(), "data:")
		if !ok {
			continue // a comment, an empty line or another field
		}
		if data = strings.TrimSpace(data); data == "[DONE]" {
			done = true
			continue
		}
		var event struct {
			ID      string          `json:"id"`
			Error   json.RawMessage `json:"error"`
			Usage   json.RawMessage `json:"usage"`
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
				Finish string `json:"finish_reason"`
			} `json:"choices"`
		}
		if json.Unmarshal([]byte(data), &event) != nil || present(event.Error) || event.ID != "" && event.ID != id {
			return none, false
		}
		for _, choice := range event.Choices {
			text.WriteString(choice.Delta.Content)
			if choice.Finish != "" {
				finish = choice.Finish
			}
		}
		if present(event.Usage) {
			raw = event.Usage
		}
	}
	var u usage
	if !done || finish == "" || finish == "error" || len(raw) > 4096 || json.Unmarshal(raw, &u) != nil || u.Prompt == nil || u.Completion == nil || u.BYOK || *u.Prompt < 0 || *u.Completion < 0 || u.Details.Reasoning < 0 || u.Details.Reasoning > *u.Completion {
		return none, false
	}
	cost, e := micros(u.Cost)
	if e != nil {
		return none, false
	}
	disposition, reply := "failed", ""
	if finish == "length" {
		disposition = "incomplete"
	} else if finish == "stop" && strings.TrimSpace(text.String()) != "" {
		disposition, reply = "completed", text.String()
	}
	return integration.Terminal(q, id, disposition, disposition, reply, integration.Usage{Input: *u.Prompt, Output: *u.Completion, Reasoning: u.Details.Reasoning, Total: *u.Prompt + *u.Completion, Micros: cost, Raw: raw}), true
}

// micros converts a cost in USD to micro-USD and rounds up, with no float.
func micros(cost json.Number) (int64, error) {
	text := cost.String()
	if len(text) == 0 || len(text) > 32 || strings.ContainsAny(text, "/xXbBoO_") {
		return 0, core.ErrInvalid
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok || r.Sign() < 0 {
		return 0, core.ErrInvalid
	}
	r.Mul(r, big.NewRat(1000000, 1))
	n, rest := new(big.Int).QuoRem(r.Num(), r.Denom(), new(big.Int))
	if rest.Sign() != 0 {
		n.Add(n, big.NewInt(1))
	}
	if !n.IsInt64() || n.Int64() > 1000000000000 {
		return 0, core.ErrInvalid
	}
	return n.Int64(), nil
}

// LookupProgress reads the ledger only. The stream of InvokeProgress is the one writer.
func (a *Adapter) LookupProgress(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	if q.ProgressVersion != 1 || q.Deadline == nil || q.Proposal.Validate() != nil {
		return runtimewire.GatewayProgress{}, core.ErrInvalid
	}
	ctx, cancel := integration.Bound(ctx, q, false)
	defer cancel()
	op, e := a.ledger.ReadModel(ctx, q, a.digest)
	if e != nil {
		return runtimewire.GatewayProgress{}, e
	}
	return integration.Observe(q, op), nil
}

// ReconcileAccounting settles a reply that was lost after its generation ID.
// It asks OpenRouter for the cost of that generation after the deadline. The
// text is not available, so the operation ends as reply_lost. OpenRouter has no
// cancel by ID, so the cancel argument has no effect.
func (a *Adapter) ReconcileAccounting(ctx context.Context, q runtimewire.GatewayRequest, _ bool) (runtimewire.GatewayResult, error) {
	var none runtimewire.GatewayResult
	if q.ProgressVersion != 1 || q.Deadline == nil || q.Proposal.Validate() != nil {
		return none, core.ErrInvalid
	}
	ctx, stop := integration.Bound(ctx, q, false)
	defer stop()
	op, e := a.ledger.ReadModel(ctx, q, a.digest)
	if errors.Is(e, core.ErrNotFound) && !time.Now().Before(*q.Deadline) {
		// The process stopped before the first ledger write. No operation can begin after the deadline.
		op, e = a.ledger.RejectModel(ctx, q, a.admission(), integration.Terminal(q, "", "rejected", "preflight_abandoned", "", integration.Usage{}))
	}
	if e != nil {
		return none, e
	}
	if op.State == "terminal" {
		return op.Result, nil
	}
	if time.Now().Before(*q.Deadline) {
		return none, runtimewire.ErrUnknown // the stream can still end
	}
	if op.State == "counting" {
		p, e := integration.Reject(ctx, a.ledger, q, a.digest, "preflight_abandoned")
		return p.Result, e
	}
	if op.ProviderID == "" {
		return none, runtimewire.ErrUnknown
	}
	resp, e := a.do(ctx, http.MethodGet, api+"/generation?"+url.Values{"id": {op.ProviderID}}.Encode(), nil)
	if e != nil {
		return none, runtimewire.ErrUnknown
	}
	defer resp.Body.Close()
	var found struct {
		Data struct {
			ID         string      `json:"id"`
			Cost       json.Number `json:"total_cost"`
			Prompt     *int64      `json:"native_tokens_prompt"`
			Completion *int64      `json:"native_tokens_completion"`
			Reasoning  int64       `json:"native_tokens_reasoning"`
			Finish     string      `json:"finish_reason"`
			Cancelled  bool        `json:"cancelled"`
			BYOK       bool        `json:"is_byok"`
		} `json:"data"`
	}
	raw, e := io.ReadAll(io.LimitReader(resp.Body, 1<<20+1))
	d := &found.Data
	if e != nil || len(raw) > 1<<20 || resp.StatusCode != http.StatusOK || json.Unmarshal(raw, &found) != nil || d.ID == "" {
		return none, runtimewire.ErrUnknown
	}
	if d.ID != op.ProviderID {
		return none, core.ErrConflict
	}
	// Only a final record is evidence of the cost. A record with no finish reason
	// that is not cancelled can still change. A count that is not there is unknown.
	if d.Finish == "" && !d.Cancelled || d.BYOK || d.Prompt == nil || d.Completion == nil || *d.Prompt < 0 || *d.Completion < 0 || d.Reasoning < 0 || d.Reasoning > *d.Completion {
		return none, runtimewire.ErrUnknown
	}
	cost, e := micros(d.Cost)
	if e != nil {
		return none, runtimewire.ErrUnknown
	}
	terminal := integration.Terminal(q, op.ProviderID, "reply_lost", "reply_lost", "", integration.Usage{Input: *d.Prompt, Output: *d.Completion, Reasoning: d.Reasoning, Total: *d.Prompt + *d.Completion, Micros: cost})
	if e = a.ledger.CompleteModel(ctx, q, a.digest, terminal); e != nil {
		return none, e
	}
	return terminal.Result, nil
}
func (a *Adapter) Invoke(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	p, e := a.InvokeProgress(ctx, q)
	if e == nil && p.Progress.State != runtimewire.Completed {
		e = runtimewire.ErrUnknown
	}
	return p.Result, e
}
func (a *Adapter) Lookup(ctx context.Context, q runtimewire.GatewayRequest) (runtimewire.GatewayResult, error) {
	p, e := a.LookupProgress(ctx, q)
	if e == nil && p.Progress.State != runtimewire.Completed {
		e = runtimewire.ErrUnknown
	}
	return p.Result, e
}
