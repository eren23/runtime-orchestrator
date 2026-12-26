package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"testing"
)

func TestExplicitEmptyCatalogDeniesGatewayAction(t *testing.T) {
	store := &Store{}
	if e := store.ConfigureGateways(context.Background(), nil); e != nil {
		t.Fatal(e)
	}
	_, e := store.gatewayConfig(core.Scope{OrganizationID: "org", ExperimentID: "run"}, &program.Gateway{Target: "model", Revision: "r1", Arguments: []byte(`{}`), Maximum: core.Budget{Micros: 1}})
	if !errors.Is(e, core.ErrDenied) {
		t.Fatalf("empty catalog allowed target: %v", e)
	}
}
