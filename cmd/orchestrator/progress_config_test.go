package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/integration/openrouter"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestUnsupportedModelProvidersAreRejected(t *testing.T) {
	for _, provider := range []string{"OpenAI", "openai", "Anthropic", "Bedrock", "OtherProvider"} {
		t.Run(provider, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "runtime.json")
			raw := fmt.Sprintf(`{"Version":1,"Mode":"production","CatalogOnly":true,"Pools":[{}],"Gateways":[{"OpenRouter":{},%q:{}}]}`, provider)
			if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := loadRuntime(path)
			if err == nil || !strings.Contains(err.Error(), "unsupported model provider") || !strings.Contains(err.Error(), provider) {
				t.Fatalf("provider selector did not receive a clear refusal: %v", err)
			}
		})
	}
}

func TestProgressConfigurationNegotiatesGatewayTransport(t *testing.T) {
	cfg := runtimeConfiguration{Version: 1, Mode: "production", CatalogOnly: true, Pools: []configuredPool{{}}, Gateways: []configuredGateway{{ID: "model", Revision: "r1", ProgressVersion: 1, Maximum: core.Budget{Micros: 10}}}}
	b, e := json.Marshal(cfg)
	if e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "runtime.json")
	if e = os.WriteFile(path, b, 0600); e != nil {
		t.Fatal(e)
	}
	got, e := loadRuntime(path)
	if e != nil || got.Gateways[0].ProgressVersion != 1 {
		t.Fatal(got, e)
	}
	for _, transport := range []runtimewire.GatewayTransport{catalogGateway{}, runtimewire.GatewayHTTP{}} {
		converted := gatewayConfiguration(got.Gateways[0], transport)
		if converted.ProgressVersion != 1 || converted.ID != "model" {
			t.Fatal(converted)
		}
		if _, ok := converted.Transport.(runtimewire.GatewayProgressTransport); !ok {
			t.Fatal("missing negotiated progress transport")
		}
	}
}

// Intent: a tool can have its own time limit in the runtime file, and a model has the time of its adapter only.
// Fault: a time limit on a model gateway. Witness: the configuration that the store gets.
// Verdict: the tool keeps its limit in the two roles, and the model gateway is refused.
func TestTimeLimitOfATool(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runtime.json")
	if e := os.WriteFile(path, []byte(`{"Version":1,"Mode":"production","CatalogOnly":true,"Pools":[{}],"Gateways":[{"ID":"tool","Revision":"r1","ProgressVersion":1,"DeadlineSeconds":30}]}`), 0600); e != nil {
		t.Fatal(e)
	}
	got, e := loadRuntime(path)
	if e != nil {
		t.Fatal(e)
	}
	for _, transport := range []runtimewire.GatewayTransport{catalogGateway{}, runtimewire.GatewayHTTP{}} {
		if cfg := gatewayConfiguration(got.Gateways[0], transport); cfg.DeadlineSeconds != 30 {
			t.Fatal(cfg)
		}
	}
	c := openrouter.Config{Model: "qwen/qwen3.8-27b", Revision: "prices-2026-11-13", Provider: "novita", Reasoning: "none", Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 320000}, Prices: openrouter.Prices{Input: 150000, Output: 1880000}, MaxOutputTokens: 2048, UsefulSeconds: 60}
	g := configuredGateway{ID: "model-mid", Revision: "r1", ProgressVersion: 1, Reconcile: true, Maximum: core.Budget{Tokens: 36000, Micros: 50000}, OpenRouter: &c, DeadlineSeconds: 30}
	if _, e = configuredModelGateway(g, nil, true); !errors.Is(e, core.ErrInvalid) {
		t.Fatal("a model gateway got a second time limit", e)
	}
}

func TestOpenRouterConfigurationCatalogAndCredentialSeparation(t *testing.T) {
	c := openrouter.Config{Model: "qwen/qwen3.8-27b", Revision: "prices-2026-11-13", Provider: "novita", Reasoning: "none", Limits: integration.Limits{Calls: 8, Input: 24000, Output: 12000, Micros: 320000}, Prices: openrouter.Prices{Input: 150000, Output: 1880000}, MaxOutputTokens: 2048, UsefulSeconds: 60}
	g := configuredGateway{ID: "model-mid", Revision: "r1", ProgressVersion: 1, Reconcile: true, Maximum: core.Budget{Tokens: 36000, Micros: 50000}, OpenRouter: &c}
	catalog, e := configuredModelGateway(g, nil, true)
	if e != nil || catalog.DeadlineSeconds != 60 || len(catalog.ConfigurationDigest) != 64 || catalog.ID != "model-mid" {
		t.Fatal(catalog, e)
	}
	if _, e = catalog.Transport.Invoke(context.Background(), runtimewire.GatewayRequest{}); !errors.Is(e, core.ErrDenied) {
		t.Fatal("catalog dispatched", e)
	}
	b, _ := json.Marshal(runtimeConfiguration{Version: 1, Mode: "production", CatalogOnly: true, Pools: []configuredPool{{}}, Gateways: []configuredGateway{g}})
	path := filepath.Join(t.TempDir(), "runtime.json")
	if e = os.WriteFile(path, b, 0600); e != nil {
		t.Fatal(e)
	}
	if got, e := loadRuntime(path); e != nil || got.Gateways[0].OpenRouter == nil || got.Gateways[0].OpenRouter.Provider != "novita" {
		t.Fatal(got, e)
	}
	c.Credential = "test-only"
	if _, e = configuredModelGateway(g, nil, true); !errors.Is(e, core.ErrInvalid) {
		t.Fatal("catalog accepted credential", e)
	}
	c.Credential = ""
	g.URL = "https://override.invalid"
	if _, e = configuredModelGateway(g, nil, true); !errors.Is(e, core.ErrInvalid) {
		t.Fatal("model endpoint override", e)
	}
}

// The example file of deploy/ must stay a complete catalog entry with no credential.
func TestOpenRouterExampleIsAValidCatalogEntry(t *testing.T) {
	raw, e := os.ReadFile("../../deploy/model-gateway-openrouter.example.json")
	if e != nil {
		t.Fatal(e)
	}
	var g configuredGateway
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.DisallowUnknownFields()
	if e = d.Decode(&g); e != nil {
		t.Fatal(e)
	}
	if catalog, e := configuredModelGateway(g, nil, true); e != nil || catalog.ID != "model-mid-a" || catalog.DeadlineSeconds != 60 {
		t.Fatal(catalog, e)
	}
}
