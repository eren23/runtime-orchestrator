package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
)

// ConfigurePhysicalLimits is startup-only and conflict checked across replicas.
// Only GlobalActive controls slots; the remaining fields preserve configuration compatibility.
func (s *Store) ConfigurePhysicalLimits(ctx context.Context, l capacity.PhysicalLimits) error {
	if !l.Valid() {
		return core.ErrInvalid
	}
	b, _ := json.Marshal(l)
	_, e := s.pool.Exec(ctx, `INSERT INTO physical_configuration(singleton,configuration) VALUES(true,$1) ON CONFLICT DO NOTHING`, b)
	if e != nil {
		return e
	}
	var old []byte
	if e = s.pool.QueryRow(ctx, `SELECT configuration FROM physical_configuration WHERE singleton`).Scan(&old); e != nil {
		return e
	}
	if !bytes.Equal(old, b) {
		return core.ErrConflict
	}
	return nil
}
func physicalLimits(ctx context.Context, tx pgx.Tx) (capacity.PhysicalLimits, error) {
	var l capacity.PhysicalLimits
	var raw []byte
	e := tx.QueryRow(ctx, `SELECT configuration FROM physical_configuration WHERE singleton`).Scan(&raw)
	if e == nil {
		e = json.Unmarshal(raw, &l)
	}
	return l, e
}
func (s *Store) configurePhysicalPool(ctx context.Context) error {
	// Defaults never overwrite limits bound by another replica.
	b, _ := json.Marshal(capacity.SmokePhysicalLimits())
	_, e := s.pool.Exec(ctx, `INSERT INTO physical_configuration(singleton,configuration) VALUES(true,$1) ON CONFLICT DO NOTHING`, b)
	return e
}

// ponytail: one plane-wide lock serializes admission. Per-pool locks if throughput matters.
const slotLock = 727184903 // the migration lock is 727184902

func admitSlot(ctx context.Context, tx pgx.Tx) error { return admitSlots(ctx, tx, 1) }

// admitSlots takes the slot lock and requires n free slots. An unreleased attempt and an idle pool pod each hold a slot.
func admitSlots(ctx context.Context, tx pgx.Tx, n int) error {
	var iso string
	e := tx.QueryRow(ctx, `SELECT current_setting('transaction_isolation') FROM (SELECT pg_advisory_xact_lock($1)) l`, slotLock).Scan(&iso)
	if e != nil {
		return e
	}
	if iso != "read committed" {
		return core.ErrDenied
	}
	l, e := physicalLimits(ctx, tx)
	if e != nil {
		return e
	}
	var held int
	// One statement, so a claim that moves a slot from pool_pods to runtime_attempts is counted one time.
	e = tx.QueryRow(ctx, `SELECT (SELECT count(*) FROM runtime_attempts WHERE NOT released)+(SELECT count(*) FROM pool_pods)`).Scan(&held)
	if e != nil {
		return e
	}
	if held+n > l.GlobalActive {
		return capacity.ErrBusy
	}
	return nil
}

// releasePhysical consumes only an exact persisted/provider-authenticated
// observation. It never infers absence, settlement, timeout or owner expiry.
// Caller already holds run authority; release is idempotent and independent of billing.
func releasePhysical(ctx context.Context, tx pgx.Tx, k core.Scope, agent, decision string, p runtimewire.Placement, prior, observed runtimewire.Object, c runtimewire.PoolConfig) error {
	exact := observed.Terminated
	if verifier, ok := c.Provider.(interface {
		ExactTermination(runtimewire.Placement, runtimewire.Object) bool
	}); ok {
		exact = verifier.ExactTermination(p, observed)
	} else if _, staged := c.Provider.(runtimewire.StagedProvider); staged {
		exact = false
	}
	if !exact {
		return nil
	}
	if prior.Binding != observed.Binding || prior.ExecutionIdentity != observed.ExecutionIdentity || observed.InputDigest != p.InputDigest || !objectMatches(p, prior) {
		return core.ErrConflict
	}
	_, e := tx.Exec(ctx, `UPDATE runtime_attempts SET released=true WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND NOT released`, k.OrganizationID, k.ExperimentID, agent, decision)
	return e
}
func physicalOwned(ctx context.Context, tx pgx.Tx, in program.Input) error {
	var input, placement []byte
	var attempt, state string
	var released bool
	e := tx.QueryRow(ctx, `SELECT input,placement,attempt,state,released FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID).Scan(&input, &placement, &attempt, &state, &released)
	if e != nil {
		return dbError(e)
	}
	var p runtimewire.Placement
	if !runtimeInputMatches(in, input) || json.Unmarshal(placement, &p) != nil || p.Binding.Attempt != attempt || p.Binding.Organization != in.Scope.OrganizationID || p.Binding.Run != in.Scope.ExperimentID || p.Binding.Agent != in.AgentID || p.InputDigest != program.Digest(input) {
		return core.ErrConflict
	}
	switch state {
	case "intent", "creating", "ready", "executing", "result":
	default:
		return core.ErrConflict
	}
	if released {
		return core.ErrDenied
	}
	return nil
}
