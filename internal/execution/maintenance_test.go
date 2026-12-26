package execution

import (
	"context"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"go.temporal.io/sdk/client"
	"sync/atomic"
	"testing"
	"time"
)

type maintenanceWitness struct {
	DeliveryStore
	later chan struct{}
}

func (s *maintenanceWitness) ClaimActivation(context.Context, string, uint64, string, time.Duration) (Claim, error) {
	return Claim{}, core.ErrNotFound
}
func (s *maintenanceWitness) CheckActivation(context.Context, string, uint64) (Activation, error) {
	return Activation{}, core.ErrNotFound
}
func (s *maintenanceWitness) DrainRetention(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}
func (s *maintenanceWitness) DrainArtifacts(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	select {
	case s.later <- struct{}{}:
	default:
	}
	return nil
}

type inertClient struct{ client.Client }

func TestMaintenanceOutageDoesNotConsumeOtherLaneDeadline(t *testing.T) {
	s := &maintenanceWitness{later: make(chan struct{}, 1)}
	d := Dispatcher{Store: s, Client: &inertClient{}, CellID: "cell", Owner: "worker", RoutingGeneration: 1, Lease: time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	select {
	case <-s.later:
	case <-time.After(2500 * time.Millisecond):
		t.Fatal("artifact maintenance could not progress while retention lane was unavailable")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("maintenance did not stop")
	}
}

// cleanupBurst has a number of cleanup attempts that are due at one time. Each pass gives unknown, as a pass
// does that is not the last pass of its attempt.
type cleanupBurst struct {
	DeliveryStore
	work               time.Duration
	due, passes, short atomic.Int64
}

func (s *cleanupBurst) CheckActivation(context.Context, string, uint64) (Activation, error) {
	return Activation{}, core.ErrNotFound
}
func (s *cleanupBurst) DrainRuntimeCleanup(ctx context.Context) error {
	if s.due.Load() == 0 {
		return core.ErrNotFound
	}
	if end, _ := ctx.Deadline(); time.Until(end) < 1900*time.Millisecond {
		s.short.Add(1)
	}
	s.due.Add(-1)
	s.passes.Add(1)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(s.work):
	}
	return runtimewire.ErrUnknown
}

// A burst of stops makes many first cleanup passes due at one time. The cleanup lane must handle the due
// attempts one after the other in one tick, and continue after a pass that gives unknown. It must start no
// pass late in its call time, because a pass that the call time cuts uses one of the 16 passes of its attempt.
func TestCleanupLaneHandlesBurstInOneTick(t *testing.T) {
	for name, c := range map[string]struct {
		work        time.Duration
		least, most int64
	}{"fast passes": {0, 20, 20}, "slow passes": {400 * time.Millisecond, 2, 4}} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := &cleanupBurst{work: c.work}
			s.due.Store(20)
			d := Dispatcher{Store: s, Client: &inertClient{}, CellID: "cell", Owner: "worker", RoutingGeneration: 1, Lease: time.Second}
			// The first tick comes after 2 s and the second after 4 s. The stop below comes between them.
			// The context has no deadline of its own, so the first call keeps its full call time.
			ctx, cancel := context.WithCancel(context.Background())
			defer time.AfterFunc(3800*time.Millisecond, cancel).Stop()
			d.RunMaintenance(ctx)
			if n := s.passes.Load(); n < c.least || n > c.most || s.short.Load() != 0 {
				t.Fatalf("the cleanup lane handled %d of 20 due attempts in one tick, want %d to %d; passes with less than 1.9 s of call time: %d", n, c.least, c.most, s.short.Load())
			}
		})
	}
}

type startWitness struct {
	client.Client
	names []string
}

func (c *startWitness) ExecuteWorkflow(_ context.Context, _ client.StartWorkflowOptions, workflow interface{}, _ ...interface{}) (client.WorkflowRun, error) {
	c.names = append(c.names, fmt.Sprint(workflow))
	return nil, nil
}

type openRoute struct{ DeliveryStore }

func (openRoute) ActivationTerminal(context.Context, Activation) (bool, error)    { return false, nil }
func (openRoute) ValidateRoute(context.Context, core.Scope, string, uint64) error { return nil }

// Intent: the dispatcher starts only AgentActivationScheduled. It refuses an activation of scheduling
// version 0 before a start, because no worker has a workflow for it.
func TestDeliverStartsOnlyTheScheduledWorkflow(t *testing.T) {
	c := &startWitness{}
	d := Dispatcher{Store: openRoute{}, Client: c, CellID: "c", Owner: "worker", RoutingGeneration: 1, Lease: time.Second}
	ctx := context.Background()
	progress := progressActivation()
	plain := progress
	plain.ProgressVersion = 0
	plain.Seal()
	for _, a := range []Activation{progress, plain} {
		if err := d.Deliver(ctx, a); !errors.Is(err, core.ErrInvalid) {
			t.Fatal("scheduling version 0 delivered", err, c.names)
		}
	}
	scheduled := progressActivation()
	scheduled.SchedulingVersion = 1
	scheduled.Seal()
	if err := d.Deliver(ctx, scheduled); err != nil || len(c.names) != 1 || c.names[0] != "AgentActivationScheduled" {
		t.Fatal(err, c.names)
	}
}
