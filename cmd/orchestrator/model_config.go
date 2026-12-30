package main

import (
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/integration/openrouter"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// Catalog-only roles bind the identical public digest and limits, without ever
// constructing a provider client or reading provider credentials.
func configuredModelGateway(g configuredGateway, ledger integration.Ledger, catalog bool) (runtimewire.GatewayConfig, error) {
	if g.OpenRouter == nil || g.URL != "" || g.Credential != "" || g.ProgressVersion != 1 || g.DeadlineSeconds != 0 || !g.Reconcile {
		return runtimewire.GatewayConfig{}, core.ErrInvalid
	}
	binding, e := g.OpenRouter.Binding()
	credential := g.OpenRouter.Credential
	if e != nil {
		return runtimewire.GatewayConfig{}, e
	}
	var transport runtimewire.GatewayTransport = catalogGateway{}
	if catalog {
		if credential != "" {
			return runtimewire.GatewayConfig{}, core.ErrInvalid
		}
	} else {
		transport, e = openrouter.New(*g.OpenRouter, ledger, nil)
	}
	if e != nil {
		return runtimewire.GatewayConfig{}, e
	}
	cfg := gatewayConfiguration(g, transport)
	cfg.DeadlineSeconds = int(binding.UsefulTimeout.Seconds())
	cfg.ConfigurationDigest = binding.Digest
	return cfg, nil
}
