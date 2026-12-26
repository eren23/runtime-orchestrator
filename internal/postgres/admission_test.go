package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"testing"
)

func TestFiniteOperatorAgentCeilingWithoutPopulation(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	l := execution.DefaultLimits()
	if l.Agents != 32 {
		t.Fatal(l.Agents)
	}
	l.Agents = 10000
	k := core.Scope{OrganizationID: "ceiling", ExperimentID: "large"}
	if _, err := s.CreateExecution(ctx, k, core.Budget{}, l); !errors.Is(err, core.ErrInvalid) {
		t.Fatal("default ceiling accepted", err)
	}
	if err := s.ConfigureAdmission(ctx, 10000); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateExecution(ctx, k, core.Budget{}, l); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := s.pool.QueryRow(ctx, "SELECT count(*) FROM agent_states").Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if err := s.ConfigureAdmission(ctx, 1000); !errors.Is(err, core.ErrConflict) {
		t.Fatal("configuration mismatch", err)
	}
	for _, n := range []int64{0, -1, 10001} {
		if err := s.ConfigureAdmission(ctx, n); !errors.Is(err, core.ErrInvalid) {
			t.Fatal(n, err)
		}
	}
	l.Agents = 10001
	if _, err := s.CreateExecution(ctx, core.Scope{OrganizationID: "ceiling", ExperimentID: "over"}, core.Budget{}, l); !errors.Is(err, core.ErrInvalid) {
		t.Fatal(err)
	}
}
