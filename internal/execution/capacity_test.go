package execution

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"testing"
	"time"
)

type gatedRuntime struct {
	RuntimeStore
	entered  chan string
	release  chan struct{}
	deadline time.Time
}

func (s *gatedRuntime) DispatchAction(ctx context.Context, a Activation) (bool, error) {
	s.entered <- a.Scope.OrganizationID
	select {
	case <-s.release:
		return true, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}
func (s *gatedRuntime) SchedulingDeadline(context.Context, core.Scope, string, string) (time.Time, error) {
	return s.deadline, nil
}
func TestTenantActivityGateYieldsWithoutProviderWork(t *testing.T) {
	s := &gatedRuntime{entered: make(chan string, 20), release: make(chan struct{}), deadline: time.Now().Add(20 * time.Minute)}
	defer close(s.release)
	acts := &Activities{Store: s, Gate: capacity.NewGate(16, 4)}
	a := Activation{Scope: core.Scope{OrganizationID: "noisy", ExperimentID: "run"}, AgentID: "a", Generation: 1, CellID: "cell", RoutingGeneration: 1, SchedulingVersion: 1}
	a.Seal()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := 0; i < 4; i++ {
		go acts.ExecutionDispatchScheduled(ctx, a)
		select {
		case <-s.entered:
		case <-time.After(time.Second):
			t.Fatal("allowed work did not reach provider boundary")
		}
	}
	done := make(chan ScheduledResult, 1)
	go func() {
		p, err := acts.ExecutionDispatchScheduled(ctx, a)
		if err != nil {
			t.Error(err)
		}
		done <- p
	}()
	select {
	case p := <-done:
		if p.Busy == nil || !p.Busy.Deadline.Equal(s.deadline) {
			t.Fatal("busy did not preserve original grant", p)
		}
	case <-s.entered:
		t.Fatal("fifth tenant call reached provider")
	case <-time.After(time.Second):
		t.Fatal("busy waited in execution slot")
	}
	quiet := a
	quiet.Scope.OrganizationID = "quiet"
	quiet.Seal()
	go acts.ExecutionDispatchScheduled(ctx, quiet)
	select {
	case tenant := <-s.entered:
		if tenant != "quiet" {
			t.Fatal(tenant)
		}
	case <-time.After(time.Second):
		t.Fatal("quiet tenant starved")
	}
}
