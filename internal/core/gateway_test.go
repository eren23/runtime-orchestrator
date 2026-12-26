package core

import "testing"

func TestGatewayRequiresExplicitTargetGrant(t *testing.T) {
	p := AgentPolicy{Role: "worker"}
	if p.Allows("gateway", "model") {
		t.Fatal("old role widened")
	}
	patch, e := DecodePolicyPatch([]byte(`{"schema_version":1,"type":"policy.patch","agent":{"id":"a","gateway_targets":["model"],"gateway_uses":2}}`))
	if e != nil {
		t.Fatal(e)
	}
	p.GatewayTargets = *patch.Agent.GatewayTargets
	p.GatewayUses = *patch.Agent.GatewayUses
	if !p.Allows("gateway", "model") || p.Allows("gateway", "other") {
		t.Fatal("target binding")
	}
}
