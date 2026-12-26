package workers

import (
	"context"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/coordination"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"os"
	"sync"
	"testing"
	"time"
)

type providerBoundary struct {
	*core.Memory
	mu          sync.Mutex
	active, max int
	tenants     map[string]int
	entered     chan string
	release     chan struct{}
}

func (s *providerBoundary) NextInput(context.Context, execution.Activation) (execution.Next, error) {
	return execution.Next{Closed: true}, nil
}
func (s *providerBoundary) DispatchAction(ctx context.Context, a execution.Activation) (bool, error) {
	s.mu.Lock()
	s.active++
	if s.active > s.max {
		s.max = s.active
	}
	s.tenants[a.Scope.OrganizationID]++
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.active--; s.tenants[a.Scope.OrganizationID]--; s.mu.Unlock() }()
	s.entered <- a.Scope.OrganizationID
	select {
	case <-s.release:
		return true, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}
func (s *providerBoundary) ReadDecision(context.Context, program.Input) (program.Output, bool, error) {
	return program.Output{}, false, nil
}
func (s *providerBoundary) RecordDecision(context.Context, program.Input, program.Output) (program.Output, error) {
	return program.Output{}, nil
}
func (s *providerBoundary) BlockActivation(context.Context, execution.Activation, string) error {
	return nil
}
func (s *providerBoundary) ValidateRoute(context.Context, core.Scope, string, uint64) error {
	return nil
}
func (s *providerBoundary) SchedulingDeadline(context.Context, core.Scope, string, string) (time.Time, error) {
	return time.Now().Add(20 * time.Minute), nil
}

// Intent: real Temporal workers keep each tenant at a quarter of the execution gate, a quiet tenant gets a permit,
// and a command control completes while provider calls wait. Two cases run: the old defaults (16 slots, a gate
// of 16) and the defaults of ParseExecutionSettings (512 slots, a gate of 64).
// Fault: the noisy tenant offers four times its share of provider calls at one time. Without the gate, the free
// slots let more than the share in (16 calls with 16 slots, all 64 calls with 512 slots).
// Witness: the provider boundary counts the calls of each tenant and records the order in which they enter.
// Verdict: the noisy tenant holds exactly its share, the quiet tenant enters next, the calls stop at
// min(slots, gate), and the command control completes.
func TestRealWorkersReserveControlAndQuietTenantProgress(t *testing.T) {
	address := os.Getenv("ORCHESTRATOR_TEST_TEMPORAL_ADDRESS")
	if address == "" {
		t.Skip("Temporal unavailable: real worker isolation unverified")
	}
	defaults, err := capacity.ParseExecutionSettings(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	slim := capacity.ExecutionSettings{Slots: 16, Gate: 16, Poll: 500 * time.Millisecond, Wait: 2 * time.Second}
	for _, set := range []capacity.ExecutionSettings{slim, defaults} {
		t.Run(fmt.Sprintf("slots%d-gate%d", set.Slots, set.Gate), func(t *testing.T) { isolation(t, address, set) })
	}
}

func isolation(t *testing.T, address string, set capacity.ExecutionSettings) {
	share := set.Gate / 4
	// No idle poller of another queue keeps a slot. The provider calls fill the slots or the gate.
	full := min(set.Slots, set.Gate)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	c, err := client.DialContext(ctx, client.Options{HostPort: address})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	// Each provider call sends one entry. The buffer keeps the entries that the test does not read.
	s := &providerBoundary{Memory: core.NewMemory(), tenants: map[string]int{}, entered: make(chan string, 1024), release: make(chan struct{})}
	cell := fmt.Sprintf("capacity-%d", time.Now().UnixNano())
	// The same wiring as the execution role in cmd/orchestrator/worker_roles.go.
	acts := &execution.Activities{Store: s, Gate: capacity.NewGate(set.Gate, set.Gate/4), Poll: set.Poll, Wait: set.Wait}
	group, err := New(c, cell, "worker", set.Slots, &coordination.Activities{Store: s, Routes: s}, acts, acts)
	if err != nil {
		t.Fatal(err)
	}
	if err = group.Start(); err != nil {
		t.Fatal(err)
	}
	defer group.Stop()
	runs := []client.WorkflowRun{}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		for _, run := range runs {
			c.TerminateWorkflow(cleanup, run.GetID(), "", "test cleanup")
			c.WorkflowService().DeleteWorkflowExecution(cleanup, &workflowservice.DeleteWorkflowExecutionRequest{Namespace: "default", WorkflowExecution: &common.WorkflowExecution{WorkflowId: run.GetID()}})
		}
	}()
	start := func(tenant string, i int) {
		a := execution.Activation{SchedulingVersion: 1, Scope: core.Scope{OrganizationID: tenant, ExperimentID: fmt.Sprint(i)}, AgentID: "a", Generation: 1, CellID: cell, RoutingGeneration: 1}
		a.Seal()
		run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: a.ID(), TaskQueue: capacity.ControlQueue(cell)}, execution.AgentActivationScheduled, a, (*execution.ProgressCheckpoint)(nil))
		if err != nil {
			t.Fatal(err)
		}
		runs = append(runs, run)
	}
	for i := 0; i < 4*share; i++ {
		start("noisy", i)
	}
	for i := 0; i < share; i++ {
		select {
		case tenant := <-s.entered:
			if tenant != "noisy" {
				t.Fatal(tenant)
			}
		case <-ctx.Done():
			t.Fatalf("noisy positive control did not occupy %d activities", share)
		}
	}
	start("quiet", 0)
	select {
	case tenant := <-s.entered:
		if tenant != "quiet" {
			t.Fatalf("noisy tenant exceeded %d provider activities: %s", share, tenant)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("quiet tenant was starved by 4x offered noisy work")
	}
	// Fill the rest of the capacity. Three tenants offer one share each. With the noisy share and the quiet call,
	// that is one call more than the gate. 16 slots: 11 more calls fill 16 slots. Gate 64: 47 more calls fill the gate.
	for _, tenant := range []string{"busy-b", "busy-c", "busy-d"} {
		for i := 0; i < share; i++ {
			start(tenant, i)
		}
	}
	for i := 0; i < full-share-1; i++ {
		select {
		case <-s.entered:
		case <-time.After(3 * time.Second):
			t.Fatal("could not fill shared execution permits")
		}
	}
	select {
	case tenant := <-s.entered:
		t.Fatalf("idle reservations and active tasks exceeded %d: %s", full, tenant)
	case <-time.After(100 * time.Millisecond):
	}
	// New command controls retain their own worker slots during provider waits.
	k := core.Scope{OrganizationID: "control", ExperimentID: "run"}
	if _, err = s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandCancel, ExpectedRevision: 1}); err != nil {
		t.Fatal(err)
	}
	in := coordination.Intent{SchedulingVersion: 1, Scope: k, Command: coordination.CommandIdentity{OperationID: "cancel"}, CellID: cell, RoutingGeneration: 1}
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: coordination.WorkflowID(k, "cancel"), TaskQueue: capacity.ControlQueue(cell)}, coordination.CommandWorkflow, in)
	if err != nil {
		t.Fatal(err)
	}
	runs = append(runs, run)
	progress, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	if err = run.Get(progress, nil); err != nil {
		t.Fatal("reserved command control did not complete", err)
	}
	receipt, err := s.Receipt(ctx, k, "cancel")
	if err != nil || receipt.State != core.Completed {
		t.Fatal(receipt, err)
	}
	s.mu.Lock()
	active, noisy, max := s.active, s.tenants["noisy"], s.max
	s.mu.Unlock()
	if active != full || noisy != share || max > set.Gate {
		t.Fatal("incorrect live allowances", active, noisy, max)
	}
	close(s.release)
	for _, run := range runs {
		if err := run.Get(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
}
