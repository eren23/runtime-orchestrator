package openrouter

import (
	"crypto/tls"
	"encoding/json"
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

func reviewed() Config {
	return Config{Model: "qwen/qwen3.8-27b", Revision: "prices-2026-11-13", Provider: "novita", Reasoning: "none", Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 320000}, Prices: Prices{Input: 150000, Output: 1880000}, MaxOutputTokens: 2048, UsefulSeconds: 60}
}

// Intent: only a reviewed, bounded configuration can become a gateway.
// Fault: one value at a time leaves its bound. Witness: Validate. Verdict: each fault is refused.
func TestConfigurationAcceptsOnlyThePinnedShape(t *testing.T) {
	if e := reviewed().Validate(); e != nil {
		t.Fatal(e)
	}
	faults := map[string]func(*Config){
		"model with no vendor":    func(c *Config) { c.Model = "qwen3.8-27b" },
		"model with two slashes":  func(c *Config) { c.Model = "qwen/qwen3.8/27b" },
		"model variant":           func(c *Config) { c.Model = "qwen/qwen3.8-27b:free" },
		"empty revision":          func(c *Config) { c.Revision = "" },
		"no provider":             func(c *Config) { c.Provider = "" },
		"provider with a query":   func(c *Config) { c.Provider = "novita?x" },
		"provider with a variant": func(c *Config) { c.Provider = "novita:free" },
		"provider with two tags":  func(c *Config) { c.Provider = "a/b/c" },
		"default reasoning":       func(c *Config) { c.Reasoning = "" },
		"high reasoning":          func(c *Config) { c.Reasoning = "high" },
		"price of zero":           func(c *Config) { c.Prices.Input = 0 },
		"price above the bound":   func(c *Config) { c.Prices.Output = 1000000001 },
		"2049 output tokens":      func(c *Config) { c.MaxOutputTokens = 2049 },
		"61 seconds":              func(c *Config) { c.UsefulSeconds = 61 },
		"no money limit":          func(c *Config) { c.Limits.Micros = 0 },
	}
	for name, fault := range faults {
		c := reviewed()
		fault(&c)
		if c.Validate() == nil {
			t.Error("accepted:", name)
		}
	}
}

// Intent: the catalog digest identifies the reviewed configuration and never the key.
// Fault: a new key, then a new provider and a new price. Witness: Binding.
// Verdict: the key does not change the digest. Each other change does.
func TestBindingHasNoCredential(t *testing.T) {
	c := reviewed()
	original, e := c.Binding()
	if e != nil || len(original.Digest) != 64 || original.UsefulTimeout.Seconds() != 60 {
		t.Fatal(original, e)
	}
	c.Credential = "a-private-key"
	if same, _ := c.Binding(); same != original {
		t.Fatal("credential in the catalog digest")
	}
	for name, change := range map[string]func(*Config){
		"provider":  func(c *Config) { c.Provider = "deepinfra" },
		"price":     func(c *Config) { c.Prices.Output++ },
		"reasoning": func(c *Config) { c.Reasoning = "low" },
		"format":    func(c *Config) { c.JSON = true },
	} {
		d := reviewed()
		change(&d)
		if other, _ := d.Binding(); other.Digest == original.Digest {
			t.Error("digest did not change with:", name)
		}
	}
}

// Intent: the request has a fixed shape. The agent supplies only the text.
// Fault: a text that tries to close the JSON string. Witness: the request bytes.
// Verdict: the bytes equal the reviewed request, and the text stays one string.
func TestRequestIsFixed(t *testing.T) {
	c := reviewed()
	got := string(c.request(`a"},"model":"other`))
	want := `{"model":"qwen/qwen3.8-27b","messages":[{"role":"user","content":"a\"},\"model\":\"other"}],"stream":true,"max_tokens":2048,"reasoning":{"effort":"none"},"provider":{"order":["novita"],"allow_fallbacks":false,"require_parameters":true,"data_collection":"deny","max_price":{"prompt":0.15,"completion":1.88}}}`
	if got != want {
		t.Fatalf("request\n got %s\nwant %s", got, want)
	}
	c.JSON, c.Reasoning = true, "low"
	got = string(c.request("x"))
	if !json.Valid([]byte(got)) || !strings.Contains(got, `"reasoning":{"effort":"low"},"response_format":{"type":"json_object"},"provider":`) {
		t.Fatal(got)
	}
}

// Intent: the settled cost is never below the cost that OpenRouter reports.
// Fault: values between two micro-USD, and values that are not a cost. Witness: micros.
// Verdict: the cost rounds up exactly. A negative, empty or huge value is refused.
func TestCostRoundsUpToOneMicroUSD(t *testing.T) {
	for cost, want := range map[string]int64{"0": 0, "0.000467": 467, "0.0000004": 1, "0.0004670001": 468, "4.67e-4": 467, "1": 1000000, "0.1": 100000, "1e-7": 1, "-0": 0} {
		if got, e := micros(json.Number(cost)); e != nil || got != want {
			t.Error(cost, got, e)
		}
	}
	for _, cost := range []string{"", "-0.000001", "1e30", "1e999999999", "1/3", "abc", "0x10"} {
		if got, e := micros(json.Number(cost)); e == nil {
			t.Error("accepted:", cost, got)
		}
	}
}

func stream(events ...string) string {
	return ": OPENROUTER PROCESSING\n\n" + "data: " + strings.Join(events, "\n\ndata: ") + "\n\n"
}

const usageEvent = `"usage":{"prompt_tokens":100,"completion_tokens":30,"total_tokens":130,"cost":0.000467,"completion_tokens_details":{"reasoning_tokens":5}}`

// Intent: only a complete stream with a cost becomes a terminal record, and only a
// completed reply carries text.
// Fault: each way a stream can end. Witness: the parsed operation.
// Verdict: the table below.
func TestStreamDispositions(t *testing.T) {
	q := runtimewire.GatewayRequest{Key: "k", Digest: "d"}
	chunk := func(content, finish string) string {
		f := "null"
		if finish != "" {
			f = `"` + finish + `"`
		}
		c, _ := json.Marshal(content)
		return `{"id":"gen-1","choices":[{"index":0,"delta":{"role":"assistant","content":` + string(c) + `},"finish_reason":` + f + `}]}`
	}
	last := func(finish string) string {
		return `{"id":"gen-1","choices":[{"index":0,"delta":{"content":""},"finish_reason":"` + finish + `"}],` + usageEvent + `}`
	}
	cases := []struct {
		name, body, disposition, text string
		terminal                      bool
	}{
		{"completed", stream(chunk("ans", ""), chunk("wer", "stop"), last("stop"), "[DONE]"), "completed", "answer", true},
		{"output limit", stream(chunk("part", "length"), last("length"), "[DONE]"), "incomplete", "", true},
		{"output limit with no text", stream(chunk("", "length"), last("length"), "[DONE]"), "incomplete", "", true},
		{"filter", stream(chunk("", "content_filter"), last("content_filter"), "[DONE]"), "failed", "", true},
		{"empty text", stream(chunk(" ", "stop"), last("stop"), "[DONE]"), "failed", "", true},
		{"tool call", stream(chunk("", "tool_calls"), last("tool_calls"), "[DONE]"), "failed", "", true},
		{"too large", stream(chunk(strings.Repeat("x", 17000), "stop"), last("stop"), "[DONE]"), "output_too_large", "", true},
		{"error chunk", stream(chunk("ans", ""), `{"id":"gen-1","error":{"code":502,"message":"Provider disconnected"},"choices":[{"index":0,"delta":{"content":""},"finish_reason":"error"}]}`), "", "", false},
		{"error chunk and then a normal end", stream(`{"id":"gen-1","error":{"code":502,"message":"Provider disconnected"},"choices":[{"index":0,"delta":{"content":"answer"},"finish_reason":"stop"}]}`, last("stop"), "[DONE]"), "", "", false},
		{"no end marker", stream(chunk("answer", "stop"), last("stop")), "", "", false},
		{"no usage", stream(chunk("answer", "stop"), "[DONE]"), "", "", false},
		{"no cost", stream(chunk("answer", "stop"), `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1}}`, "[DONE]"), "", "", false},
		{"negative tokens", stream(chunk("answer", "stop"), `{"choices":[],"usage":{"prompt_tokens":-1,"completion_tokens":1,"cost":0}}`, "[DONE]"), "", "", false},
		{"malformed chunk", stream(chunk("answer", "stop"), `{"choices":`, "[DONE]"), "", "", false},
		// The usage of another generation is not evidence for this one.
		{"another generation in a chunk", stream(strings.Replace(chunk("answer", "stop"), "gen-1", "gen-2", 1), last("stop"), "[DONE]"), "", "", false},
		{"another generation in the usage event", stream(chunk("answer", "stop"), strings.Replace(last("stop"), "gen-1", "gen-2", 1), "[DONE]"), "", "", false},
		// A token count that is not there is unknown. It is not zero.
		{"no prompt token count", stream(chunk("answer", "stop"), `{"choices":[],"usage":{"completion_tokens":1,"cost":0.000467}}`, "[DONE]"), "", "", false},
		{"null completion token count", stream(chunk("answer", "stop"), `{"choices":[],"usage":{"prompt_tokens":1,"completion_tokens":null,"cost":0.000467}}`, "[DONE]"), "", "", false},
		// A reply that a provider key of the account paid has a cost outside of OpenRouter.
		{"paid by a provider key of the account", stream(chunk("answer", "stop"), `{"id":"gen-1","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"cost":0.00002,"is_byok":true}}`, "[DONE]"), "", "", false},
		{"more reasoning tokens than completion tokens", stream(chunk("answer", "stop"), `{"id":"gen-1","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":30,"cost":0.000467,"completion_tokens_details":{"reasoning_tokens":31}}}`, "[DONE]"), "", "", false},
		{"reasoning and no text", stream(`{"id":"gen-1","choices":[{"index":0,"delta":{"reasoning":"think"},"finish_reason":"stop"}]}`, last("stop"), "[DONE]"), "failed", "", true},
		{"CRLF line ends", strings.ReplaceAll(stream(chunk("answer", "stop"), last("stop"), "[DONE]"), "\n", "\r\n"), "completed", "answer", true},
		{"a line above 1 MiB", stream(chunk(strings.Repeat("x", 1<<20), "stop"), last("stop"), "[DONE]"), "", "", false},
		{"empty body", "", "", "", false},
	}
	for _, c := range cases {
		op, ok := read(q, "gen-1", strings.NewReader(c.body))
		if ok != c.terminal {
			t.Error(c.name, "terminal:", ok)
			continue
		}
		if !ok {
			continue
		}
		var body struct{ Disposition, Text string }
		if e := json.Unmarshal(op.Result.Response, &body); e != nil {
			t.Fatal(e)
		}
		if op.State != "terminal" || op.ProviderID != "gen-1" || op.Disposition != c.disposition || body.Disposition != c.disposition || body.Text != c.text || op.Usage.Input != 100 || op.Usage.Output != 30 || op.Usage.Reasoning != 5 || op.Usage.Total != 130 || op.Usage.Micros != 467 || op.Result.Usage.Micros != 467 {
			t.Error(c.name, op.Disposition, body, op.Usage)
		}
	}
	// The last usage event is the cost of the generation.
	early := `{"id":"gen-1","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":1,"cost":0.000001}}`
	if op, ok := read(q, "gen-1", strings.NewReader(stream(chunk("answer", "stop"), early, last("stop"), "[DONE]"))); !ok || op.Usage.Micros != 467 || op.Usage.Input != 100 || op.Usage.Output != 30 {
		t.Error("the last usage event did not win:", ok, op.Usage)
	}
}

// Intent: the adapter reaches OpenRouter directly and never follows it elsewhere.
// Fault: none. Witness: the default client. Verdict: no proxy, TLS 1.2 or newer, no redirect.
func TestDefaultClientHasNoProxyAndNoRedirect(t *testing.T) {
	c := reviewed()
	if _, e := New(c, struct{ integration.Ledger }{}, nil); e == nil {
		t.Fatal("adapter with no credential")
	}
	c.Credential = "fixture-only"
	if _, e := New(c, nil, nil); e == nil {
		t.Fatal("adapter with no ledger")
	}
	a, e := New(c, struct{ integration.Ledger }{}, nil)
	if e != nil {
		t.Fatal(e)
	}
	transport, ok := a.http.Transport.(*http.Transport)
	if !ok || transport.Proxy != nil || transport.TLSClientConfig.MinVersion != tls.VersionTLS12 || a.http.CheckRedirect(nil, nil) != http.ErrUseLastResponse {
		t.Fatal("client is not pinned")
	}
}

// Fault: fractional charges in separate terms, and products/sums beyond int64.
// Witness: Charge's returned micro-USD and error. Verdict: round the aggregate
// once (12.6 -> 13, never 14), and refuse overflow without returning a charge.
func TestPriceRoundsAggregateMicroUSDOnce(t *testing.T) {
	// The removed adapter's case: two input tokens, one cached and one cache
	// write, plus one output token. No ordinary input tokens remain.
	got, err := integration.Charge([2]int64{0, 2000000}, [2]int64{1, 10000000}, [2]int64{1, 100000}, [2]int64{1, 2500000})
	if err != nil || got != 13 {
		t.Fatal("aggregate charge", got, err)
	}
	for name, terms := range map[string][][2]int64{
		"product":  {{math.MaxInt64, math.MaxInt64}, {1, 1}},
		"sum":      {{1, math.MaxInt64 / 2}, {1, math.MaxInt64 / 2}},
		"rounding": {{1, math.MaxInt64 - 999998}},
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := integration.Charge(terms...); err == nil || got != 0 {
				t.Fatal("price overflow accepted", got, err)
			}
		})
	}
}
