// Package coordination owns durable progression; PostgreSQL remains authority.
package coordination

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"log/slog"
	"time"
)

type CommandIdentity struct{ OperationID, Digest string }
type Intent struct {
	SchedulingVersion int `json:",omitempty"`
	Scope             core.Scope
	Command           CommandIdentity
	CellID            string
	RoutingGeneration uint64
}

func identity(c core.Command) CommandIdentity {
	if c.Payload == nil {
		c.Payload = []byte{}
	}
	b, _ := json.Marshal(c)
	sum := sha256.Sum256(b)
	return CommandIdentity{c.OperationID, hex.EncodeToString(sum[:])}
}
func WorkflowID(k core.Scope, op string) string {
	b, _ := json.Marshal([]string{k.OrganizationID, k.ExperimentID, op})
	sum := sha256.Sum256(b)
	return "command-" + hex.EncodeToString(sum[:])
}
func ControlTaskQueue(cell string) string { return capacity.ControlQueue(cell) }

// TaskQueue is the control queue. Delivery and CommandWorkflow accept only scheduling version 1.
func (in Intent) TaskQueue() string { return ControlTaskQueue(in.CellID) }

type DeliveryStore interface {
	ClaimNext(context.Context, string, time.Time, time.Duration) (core.Scope, core.Claim, error)
	ValidateRoute(context.Context, core.Scope, string, uint64) error
	Ack(context.Context, core.Scope, core.Claim, time.Time) error
}
type Delivery interface {
	Deliver(context.Context, Intent) error
}
type Dispatcher struct {
	Store               DeliveryStore
	Delivery            Delivery
	Owner, CellID       string
	RoutingGeneration   uint64
	Lease, PollInterval time.Duration
}

func (d *Dispatcher) invalid() bool {
	return d.Store == nil || d.Delivery == nil || d.Owner == "" || d.CellID == "" || d.RoutingGeneration == 0 || d.Lease < time.Second || d.Lease > 5*time.Minute
}

func (d *Dispatcher) Once(ctx context.Context) error {
	if d.invalid() {
		return core.ErrInvalid
	}
	// One deadline covers claim, start/reconciliation and acknowledgment.
	call, cancel := context.WithTimeout(ctx, d.Lease*3/4)
	defer cancel()
	k, c, e := d.Store.ClaimNext(call, d.Owner, time.Now(), d.Lease)
	if e != nil {
		return e
	}
	if e = d.Store.ValidateRoute(call, k, d.CellID, d.RoutingGeneration); e != nil {
		return e
	}
	in := Intent{SchedulingVersion: c.SchedulingVersion, Scope: k, Command: identity(c.Command), CellID: d.CellID, RoutingGeneration: d.RoutingGeneration}
	if e = d.Delivery.Deliver(call, in); e != nil {
		return e
	}
	return d.Store.Ack(call, k, c, time.Now())
}
func (d *Dispatcher) Run(ctx context.Context) error {
	if d.invalid() {
		return core.ErrInvalid
	}
	var last time.Time
	interval := d.PollInterval
	if interval < 100*time.Millisecond {
		interval = 250 * time.Millisecond
	}
	for {
		completed, e := capacity.Drain(ctx, d.Once)
		if ctx.Err() != nil {
			return nil
		}
		if e != nil && time.Since(last) >= 5*time.Second {
			slog.Warn("command delivery deferred", "code", "unavailable")
			last = time.Now()
		}
		if completed == 32 {
			continue
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
