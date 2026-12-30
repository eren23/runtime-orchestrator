package main

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

func gatewayConfiguration(g configuredGateway, t runtimewire.GatewayTransport) runtimewire.GatewayConfig {
	return runtimewire.GatewayConfig{ProgressVersion: g.ProgressVersion, DeadlineSeconds: g.DeadlineSeconds, ID: g.ID, Revision: g.Revision, Organizations: g.Organizations, Maximum: g.Maximum, Reconcile: g.Reconcile, Transport: t}
}
func (catalogGateway) InvokeProgress(context.Context, runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	return runtimewire.GatewayProgress{}, core.ErrDenied
}
func (catalogGateway) LookupProgress(context.Context, runtimewire.GatewayRequest) (runtimewire.GatewayProgress, error) {
	return runtimewire.GatewayProgress{}, core.ErrDenied
}
