package postgres

import (
	"bytes"
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
	"math"
	"time"
)

func commandRow(row pgx.Row) (core.Command, core.Receipt, error) {
	var c core.Command
	var r core.Receipt
	e := row.Scan(&c.OperationID, &c.IdempotencyKey, &c.Kind, &c.ExpectedRevision, &c.Payload, &r.Revision, &r.State, &r.PolicyEffect)
	r.OperationID = c.OperationID
	return c, r, dbError(e)
}

const commandFields = "operation,idempotency,kind,expected,payload,revision,state,policy_effect"

func (s *Store) Accept(ctx context.Context, k core.Scope, c core.Command) (out core.Receipt, err error) {
	if c.Kind == core.CommandCloseRetention || c.Kind == core.CommandPinEvidence {
		return s.acceptRetention(ctx, k, c)
	}
	change := c.Change()
	if change == nil || !revision(c.ExpectedRevision) {
		return out, core.ErrInvalid
	}
	err = s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		old, r, e := commandRow(tx.QueryRow(ctx, "SELECT "+commandFields+" FROM commands WHERE org=$1 AND run=$2 AND idempotency=$3", k.OrganizationID, k.ExperimentID, c.IdempotencyKey))
		if e == nil {
			if old.OperationID != c.OperationID || old.Kind != c.Kind || old.ExpectedRevision != c.ExpectedRevision || !bytes.Equal(old.Payload, c.Payload) {
				return core.ErrConflict
			}
			r.State = core.Accepted
			out = r
			return nil
		}
		if !errors.Is(e, core.ErrNotFound) {
			return e
		}
		var exists bool
		if e = tx.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM commands WHERE org=$1 AND run=$2 AND operation=$3)", k.OrganizationID, k.ExperimentID, c.OperationID).Scan(&exists); e != nil {
			return e
		}
		if exists || x.Revision != c.ExpectedRevision {
			return core.ErrConflict
		}
		if x.Fenced {
			return core.ErrDenied
		}
		if x.Revision == math.MaxInt64 {
			return core.ErrExhausted
		}
		update, updating := change.(core.PolicyUpdate)
		if updating {
			patch, e := core.DecodePolicyPatch(update)
			if e != nil {
				return e
			}
			if e = applyPolicy(ctx, tx, k, patch); e != nil {
				return e
			}
		}
		out = c.AcceptedReceipt(x.Revision+1, change)
		if _, e = tx.Exec(ctx, "UPDATE experiments SET revision=$3,fenced=$4 WHERE org=$1 AND id=$2", k.OrganizationID, k.ExperimentID, out.Revision, !updating); e != nil {
			return e
		}
		if !updating {
			if e = pullCreatingCleanup(ctx, tx, k, ""); e != nil {
				return e
			}
		}
		if _, e = tx.Exec(ctx, "INSERT INTO commands(org,run,operation,idempotency,kind,expected,payload,revision,state,policy_effect) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'accepted',$9)", k.OrganizationID, k.ExperimentID, c.OperationID, c.IdempotencyKey, c.Kind, c.ExpectedRevision, nonnil(c.Payload), out.Revision, out.PolicyEffect); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, `INSERT INTO command_scheduling(org,run,operation,version) VALUES($1,$2,$3,1)`, k.OrganizationID, k.ExperimentID, c.OperationID); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, "INSERT INTO outbox(org,run,operation) VALUES($1,$2,$3)", k.OrganizationID, k.ExperimentID, c.OperationID); e != nil {
			return e
		}
		return event(ctx, tx, k, "accepted", c.OperationID)
	})
	return
}
func (s *Store) Receipt(ctx context.Context, k core.Scope, op string) (core.Receipt, error) {
	if !validScope(k) || !validID(op) {
		return core.Receipt{}, core.ErrInvalid
	}
	_, r, e := commandRow(s.pool.QueryRow(ctx, "SELECT "+commandFields+" FROM commands WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, op))
	return r, e
}
func (s *Store) Advance(ctx context.Context, k core.Scope, op string, state core.CommandState) error {
	if !validID(op) {
		return core.ErrInvalid
	}
	return s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		_, r, e := commandRow(tx.QueryRow(ctx, "SELECT "+commandFields+" FROM commands WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, op))
		if e != nil {
			return e
		}
		if state == r.State {
			return nil
		}
		if !(r.State == core.Accepted && state == core.Applied || r.State == core.Applied && state == core.Completed) {
			return core.ErrConflict
		}
		if _, e = tx.Exec(ctx, "UPDATE commands SET state=$4 WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, op, state); e != nil {
			return e
		}
		return event(ctx, tx, k, string(state), op)
	})
}
func (s *Store) Claim(ctx context.Context, k core.Scope, owner string, now time.Time, lease time.Duration) (out core.Claim, err error) {
	if !validID(owner) || now.IsZero() || lease < time.Microsecond || !now.Add(lease).After(now) {
		return out, core.ErrInvalid
	}
	now = now.UTC().Truncate(time.Microsecond)
	until := now.Add(lease).Truncate(time.Microsecond)
	err = s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		e := tx.QueryRow(ctx, "SELECT operation,generation FROM outbox WHERE org=$1 AND run=$2 AND ready_at<=$3 ORDER BY ready_at,operation LIMIT 1 FOR UPDATE", k.OrganizationID, k.ExperimentID, now).Scan(&out.OperationID, &out.Generation)
		if e != nil {
			return dbError(e)
		}
		if out.Generation == math.MaxInt64 {
			return core.ErrExhausted
		}
		out.Generation++
		out.Owner = owner
		out.AcquiredAt = now
		out.Until = until
		if _, e = tx.Exec(ctx, "UPDATE outbox SET owner=$4,generation=$5,acquired_at=$6,ready_at=$7 WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, out.OperationID, owner, out.Generation, now, until); e != nil {
			return e
		}
		out.Command, _, e = commandRow(tx.QueryRow(ctx, "SELECT "+commandFields+" FROM commands WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, out.OperationID))
		if e != nil {
			return e
		}
		return tx.QueryRow(ctx, `SELECT COALESCE((SELECT version FROM command_scheduling WHERE org=$1 AND run=$2 AND operation=$3),0)`, k.OrganizationID, k.ExperimentID, out.OperationID).Scan(&out.SchedulingVersion)
	})
	return
}
func (s *Store) Ack(ctx context.Context, k core.Scope, c core.Claim, now time.Time) error {
	if !validID(c.OperationID) || !validID(c.Owner) || now.IsZero() || !revision(c.Generation) {
		return core.ErrInvalid
	}
	return s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		var owner string
		var gen uint64
		var acquired *time.Time
		var until *time.Time
		e := tx.QueryRow(ctx, "SELECT owner,generation,acquired_at,CASE WHEN owner='' THEN NULL ELSE ready_at END FROM outbox WHERE org=$1 AND run=$2 AND operation=$3 FOR UPDATE", k.OrganizationID, k.ExperimentID, c.OperationID).Scan(&owner, &gen, &acquired, &until)
		if e != nil {
			return dbError(e)
		}
		if owner == "" || owner != c.Owner || gen != c.Generation || acquired == nil || until == nil || now.Before(*acquired) || !now.Before(*until) {
			return core.ErrConflict
		}
		_, e = tx.Exec(ctx, "DELETE FROM outbox WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, c.OperationID)
		return e
	})
}

// ReadyScopes queries only the indexed outbox, with a bounded candidate window.
// A busy scope may be returned again; dispatchers must tolerate Claim conflicts.
func (s *Store) ReadyScopes(ctx context.Context, now time.Time, limit int) ([]core.Scope, error) {
	if now.IsZero() || limit < 1 || limit > 100 {
		return nil, core.ErrInvalid
	}
	rows, e := s.pool.Query(ctx, "SELECT DISTINCT org,run FROM (SELECT org,run FROM outbox WHERE ready_at<=$1 ORDER BY ready_at,org,run,operation LIMIT $2) candidates", now, limit)
	if e != nil {
		return nil, e
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[core.Scope])
}
func (s *Store) ClaimNext(ctx context.Context, owner string, now time.Time, lease time.Duration) (core.Scope, core.Claim, error) {
	if !validID(owner) || lease < time.Microsecond || now.IsZero() {
		return core.Scope{}, core.Claim{}, core.ErrInvalid
	}
	scopes, e := s.ReadyScopes(ctx, now, 100)
	if e != nil {
		return core.Scope{}, core.Claim{}, e
	}
	for _, k := range scopes {
		c, e := s.Claim(ctx, k, owner, now, lease)
		if errors.Is(e, core.ErrNotFound) {
			continue
		}
		return k, c, e
	}
	return core.Scope{}, core.Claim{}, core.ErrNotFound
}
