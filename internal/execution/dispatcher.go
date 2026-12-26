package execution

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"log/slog"
	"sync"
	"time"
)

const activationMemo = "orchestrator.activation.v1"

type DeliveryStore interface {
	ClaimActivation(context.Context, string, uint64, string, time.Duration) (Claim, error)
	AckActivation(context.Context, Claim) error
	ActivationTerminal(context.Context, Activation) (bool, error)
	CheckActivation(context.Context, string, uint64) (Activation, error)
	BlockActivation(context.Context, Activation, string) error
	ValidateRoute(context.Context, core.Scope, string, uint64) error
}
type Dispatcher struct {
	DispatchOnly      bool
	Store             DeliveryStore
	Client            client.Client
	CellID, Owner     string
	RoutingGeneration uint64
	Lease             time.Duration
}

func (d *Dispatcher) valid() bool {
	return d.Store != nil && d.Client != nil && d.CellID != "" && d.Owner != "" && d.RoutingGeneration > 0 && d.Lease >= time.Second && d.Lease <= time.Minute
}
func (d *Dispatcher) Deliver(ctx context.Context, a Activation) error {
	// Workers have only AgentActivationScheduled, the workflow of scheduling version 1.
	if e := a.Validate(); e != nil || a.SchedulingVersion != 1 {
		return core.ErrInvalid
	}
	terminal, e := d.Store.ActivationTerminal(ctx, a)
	if e != nil || terminal {
		return e
	}
	if e = d.Store.ValidateRoute(ctx, a.Scope, a.CellID, a.RoutingGeneration); e != nil {
		return e
	}
	_, e = d.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: a.ID(), WorkflowExecutionErrorWhenAlreadyStarted: true, TaskQueue: a.TaskQueue(), WorkflowIDReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE, WorkflowIDConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL, WorkflowExecutionTimeout: 24 * time.Hour, Memo: map[string]interface{}{activationMemo: a}}, "AgentActivationScheduled", a, (*ProgressCheckpoint)(nil))
	if e == nil {
		return nil
	}
	_, verified := d.describe(ctx, a)
	if verified != nil {
		if errors.Is(verified, core.ErrConflict) {
			return verified
		}
		return e
	}
	return nil
}
func (d *Dispatcher) describe(ctx context.Context, a Activation) (enumspb.WorkflowExecutionStatus, error) {
	desc, e := d.Client.DescribeWorkflowExecution(ctx, a.ID(), "")
	if e != nil {
		return 0, e
	}
	info := desc.GetWorkflowExecutionInfo()
	if info == nil || desc.GetExecutionConfig().GetTaskQueue().GetName() != a.TaskQueue() {
		return 0, core.ErrConflict
	}
	p := info.GetMemo().GetFields()[activationMemo]
	var got Activation
	if p == nil || converter.GetDefaultDataConverter().FromPayload(p, &got) != nil || got != a {
		return 0, core.ErrConflict
	}
	if len(info.GetMemo().GetFields()) != 1 || info.GetType().GetName() != "AgentActivationScheduled" {
		return 0, core.ErrConflict
	}
	return info.GetStatus(), nil
}
func (d *Dispatcher) Once(ctx context.Context) error {
	if !d.valid() {
		return core.ErrInvalid
	}
	call, cancel := context.WithTimeout(ctx, d.Lease*3/4)
	defer cancel()
	c, e := d.Store.ClaimActivation(call, d.CellID, d.RoutingGeneration, d.Owner, d.Lease)
	if e != nil {
		return e
	}
	if e = d.Deliver(call, c.Activation); e != nil {
		return e
	}
	return d.Store.AckActivation(call, c)
}
func (d *Dispatcher) Reconcile(ctx context.Context) error {
	a, e := d.Store.CheckActivation(ctx, d.CellID, d.RoutingGeneration)
	if e != nil {
		return e
	}
	status, e := d.describe(ctx, a)
	if e != nil {
		return e
	}
	if status == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return nil
	}
	terminal, e := d.Store.ActivationTerminal(ctx, a)
	if e != nil || terminal {
		return e
	}
	return d.Store.BlockActivation(ctx, a, "workflow_terminal")
}
func (d *Dispatcher) Run(ctx context.Context) error {
	if !d.valid() {
		return core.ErrInvalid
	}
	maintenance, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if !d.DispatchOnly {
			d.RunMaintenance(maintenance)
		}
	}()
	defer func() { stop(); <-done }()
	var last time.Time
	for {
		completed, err := capacity.Drain(ctx, d.Once)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil && time.Since(last) >= 5*time.Second {
			slog.Warn("agent delivery deferred", "code", diagnostic(err))
			last = time.Now()
		}
		if completed == 32 {
			continue
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}

// Each lane owns one bounded call at a time and its own deadline. An unavailable
// provider in one maintenance lane cannot consume another lane's context.
func (d *Dispatcher) RunMaintenance(ctx context.Context) {
	lanes := []func(context.Context) error{d.Reconcile}
	if s, ok := d.Store.(interface{ DrainRetention(context.Context) error }); ok {
		lanes = append(lanes, s.DrainRetention)
	}
	if s, ok := d.Store.(interface{ DrainArtifacts(context.Context) error }); ok {
		lanes = append(lanes, s.DrainArtifacts)
	}
	if s, ok := d.Store.(interface{ DrainRuntimeCleanup(context.Context) error }); ok {
		// A burst of stops makes many first cleanup passes due at one time. This lane handles the due attempts
		// one after the other. An unknown result is the normal result of a pass that is not the last pass, so
		// the lane continues after it. Each other error ends the call. The lane starts a pass only in the first
		// second of its call time, so each pass keeps 2 s.
		lanes = append(lanes, func(ctx context.Context) error {
			start := time.Now()
			for {
				e := s.DrainRuntimeCleanup(ctx)
				if e != nil && !errors.Is(e, runtimewire.ErrUnknown) || time.Since(start) >= time.Second {
					return e
				}
			}
		})
	}
	if s, ok := d.Store.(interface{ DrainModelAccounting(context.Context) error }); ok {
		lanes = append(lanes, s.DrainModelAccounting)
	}
	if s, ok := d.Store.(interface{ DrainBlockedRetries(context.Context) error }); ok {
		lanes = append(lanes, s.DrainBlockedRetries)
	}
	// With no pool on start "pool" and no pool row, the role runs no pool lane. An error of the check runs the lane.
	if s, ok := d.Store.(poolStore); ok && poolActive(ctx, s) {
		// The idle pods of a crashed process have no owner. The start retires them, and the lane cleans them up.
		if e := s.RetirePool(ctx); e != nil {
			slog.Warn("maintenance deferred", "code", diagnostic(e))
		}
		// The lane reads the pool about every 250 ms in the first 1.5 s of each call, so a used pod gets its successor soon.
		lanes = append(lanes, func(ctx context.Context) error {
			start := time.Now()
			for {
				_, e := s.DrainPool(ctx, true)
				if e != nil && !errors.Is(e, runtimewire.ErrUnknown) || time.Since(start) >= 1500*time.Millisecond {
					return e
				}
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(250 * time.Millisecond):
				}
			}
		})
		defer stopPool(ctx, s)
	}
	var wg sync.WaitGroup
	for _, lane := range lanes {
		wg.Add(1)
		go func(lane func(context.Context) error) {
			defer wg.Done()
			ticker := time.NewTicker(2 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					call, cancel := context.WithTimeout(ctx, 3*time.Second)
					err := lane(call)
					cancel()
					if err != nil && !errors.Is(err, core.ErrNotFound) && ctx.Err() == nil {
						slog.Warn("maintenance deferred", "code", diagnostic(err))
					}
				}
			}
		}(lane)
	}
	wg.Wait()
}

type poolStore interface {
	PoolActive(context.Context) (bool, error)
	RetirePool(context.Context) error
	DrainPool(context.Context, bool) (int, error)
}

func poolActive(ctx context.Context, s poolStore) bool {
	active, e := s.PoolActive(ctx)
	return e != nil || active
}

// stopPool retires the idle pods at the stop of the maintenance role and cleans them up for at most 8 s, with no refill.
// A pod that stays ends at its pod deadline, and the next start cleans up its row.
func stopPool(ctx context.Context, s poolStore) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Second)
	defer cancel()
	if s.RetirePool(ctx) != nil {
		return
	}
	for ctx.Err() == nil {
		if left, e := s.DrainPool(ctx, false); e == nil && left == 0 {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func diagnostic(e error) string {
	if errors.Is(e, core.ErrConflict) {
		return "conflict"
	}
	if errors.Is(e, core.ErrDenied) {
		return "denied"
	}
	if errors.Is(e, core.ErrInvalid) {
		return "invalid"
	}
	return "unavailable"
}

// TaskQueue is the control queue. Deliver and AgentActivationScheduled accept only scheduling version 1.
func (a Activation) TaskQueue() string { return capacity.ControlQueue(a.CellID) }
