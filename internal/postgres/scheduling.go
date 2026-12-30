package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

// SchedulingDeadline only observes previously accepted authority. It neither
// admits an operation nor increments any provider, retry, or uncertainty budget.
// A step that has its grant keeps it: a later limit of the run does not count.
func (s *Store) SchedulingDeadline(ctx context.Context, k core.Scope, agent, decision string) (time.Time, error) {
	if !validScope(k) || !validID(agent) {
		return time.Time{}, core.ErrInvalid
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return time.Time{}, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if err = retentionGuard(ctx, tx, k, false); err != nil {
		return time.Time{}, err
	}
	_, deadline, _, err := limits(ctx, tx, k)
	if err != nil {
		return deadline, err
	}
	capDeadline := func(d time.Time) {
		if !d.IsZero() && d.Before(deadline) {
			deadline = d
		}
	}
	if decision != "" {
		_, grant, exists, err := stepGrant(ctx, tx, k, agent, decision)
		if err != nil {
			return deadline, err
		}
		if exists {
			deadline = grant
		}
		var placement, object []byte
		err = tx.QueryRow(ctx, `SELECT placement,object FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, k.OrganizationID, k.ExperimentID, agent, decision).Scan(&placement, &object)
		if err == nil {
			var p runtimewire.Placement
			var o runtimewire.Object
			if json.Unmarshal(placement, &p) != nil || (object != nil && json.Unmarshal(object, &o) != nil) {
				return deadline, core.ErrConflict
			}
			capDeadline(runtimeProgress(p, o, runtimewire.Running).Deadline)
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return deadline, err
		}
	} else {
		// At most one pending action can be dispatched by the next activation poll.
		var raw []byte
		err = tx.QueryRow(ctx, `SELECT COALESCE(g.request,'{}'),COALESCE(s.deadline,$4) FROM proposed_actions a LEFT JOIN gateway_attempts g USING(org,run,agent,action) LEFT JOIN agent_step_grants s USING(org,run,agent,decision) WHERE org=$1 AND run=$2 AND agent=$3 AND a.state='pending' ORDER BY decision,a.action_index LIMIT 1`, k.OrganizationID, k.ExperimentID, agent, deadline).Scan(&raw, &deadline)
		if err == nil {
			var q runtimewire.GatewayRequest
			if json.Unmarshal(raw, &q) != nil {
				return deadline, core.ErrConflict
			}
			if q.Deadline != nil {
				capDeadline(*q.Deadline)
			}
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return deadline, err
		}
	}
	return deadline, nil
}
