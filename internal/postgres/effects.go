package postgres

import (
	"bytes"
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
)

const effectFields = "operation,expected,maximum_tokens,maximum_micros,payload,state,actual_tokens,actual_micros"

func effectRow(row pgx.Row) (core.Effect, error) {
	var v core.Effect
	e := row.Scan(&v.Request.OperationID, &v.Request.ExpectedRevision, &v.Request.Maximum.Tokens, &v.Request.Maximum.Micros, &v.Request.Payload, &v.State, &v.Actual.Tokens, &v.Actual.Micros)
	return v, dbError(e)
}
func (s *Store) GetEffect(ctx context.Context, k core.Scope, op string) (core.Effect, error) {
	if !validScope(k) || !validID(op) {
		return core.Effect{}, core.ErrInvalid
	}
	return effectRow(s.pool.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, op))
}
func (s *Store) Reserve(ctx context.Context, k core.Scope, q core.EffectRequest) (out core.Effect, err error) {
	if !validID(q.OperationID) || !validBudget(q.Maximum) || len(q.Payload) > 65536 || !revision(q.ExpectedRevision) {
		return out, core.ErrInvalid
	}
	err = s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		v, e := effectRow(tx.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, q.OperationID))
		if e == nil {
			if v.Request.ExpectedRevision != q.ExpectedRevision || v.Request.Maximum != q.Maximum || !bytes.Equal(v.Request.Payload, q.Payload) {
				return core.ErrConflict
			}
			out = v
			return nil
		}
		if !errors.Is(e, core.ErrNotFound) {
			return e
		}
		if e := s.freshAuthority(ctx, tx, k, false); e != nil {
			return e
		}
		if x.Fenced || x.Paused {
			return core.ErrDenied
		}
		if x.Revision != q.ExpectedRevision {
			return core.ErrConflict
		}
		if q.Maximum.Tokens > x.Limit.Tokens-x.Used.Tokens-x.Reserved.Tokens || q.Maximum.Micros > x.Limit.Micros-x.Used.Micros-x.Reserved.Micros {
			return core.ErrExhausted
		}
		if _, e = tx.Exec(ctx, "INSERT INTO effects(org,run,operation,expected,maximum_tokens,maximum_micros,payload,state) VALUES($1,$2,$3,$4,$5,$6,$7,'reserved')", k.OrganizationID, k.ExperimentID, q.OperationID, q.ExpectedRevision, q.Maximum.Tokens, q.Maximum.Micros, nonnil(q.Payload)); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, "UPDATE experiments SET reserved_tokens=reserved_tokens+$3,reserved_micros=reserved_micros+$4 WHERE org=$1 AND id=$2", k.OrganizationID, k.ExperimentID, q.Maximum.Tokens, q.Maximum.Micros); e != nil {
			return e
		}
		if e = bindRecoveryAdmission(ctx, tx, k, "effect", "", q.OperationID); e != nil {
			return e
		}
		q.Payload = bytes.Clone(q.Payload)
		out = core.Effect{Request: q, State: core.Reserved}
		return event(ctx, tx, k, "reserved", q.OperationID)
	})
	return
}
func (s *Store) effectMutation(ctx context.Context, k core.Scope, op string, f func(pgx.Tx, core.Experiment, core.Effect) error) error {
	if !validID(op) {
		return core.ErrInvalid
	}
	return s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		v, e := effectRow(tx.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, op))
		if e != nil {
			return e
		}
		return f(tx, x, v)
	})
}
func effectState(ctx context.Context, tx pgx.Tx, k core.Scope, op string, state core.EffectState) error {
	_, e := tx.Exec(ctx, "UPDATE effects SET state=$4 WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, op, state)
	if e != nil {
		return e
	}
	return event(ctx, tx, k, string(state), op)
}
func (s *Store) Dispatch(ctx context.Context, k core.Scope, op string, rev uint64) error {
	if !validID(op) || !revision(rev) {
		return core.ErrInvalid
	}
	return s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		if _, e := s.admissionAuthority(ctx, tx, k, "effect", "", op); e != nil {
			return e
		}
		if x.Fenced || x.Paused {
			return core.ErrDenied
		}
		if x.Revision != rev {
			return core.ErrConflict
		}
		v, e := effectRow(tx.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, op))
		if e != nil {
			return e
		}
		if v.State != core.Reserved {
			return core.ErrConflict
		}
		return effectState(ctx, tx, k, op, core.Dispatched)
	})
}
func (s *Store) MarkUnknown(ctx context.Context, k core.Scope, op string) error {
	return s.effectMutation(ctx, k, op, func(tx pgx.Tx, x core.Experiment, v core.Effect) error {
		if v.State == core.Unknown {
			return nil
		}
		if v.State != core.Dispatched {
			return core.ErrConflict
		}
		return effectState(ctx, tx, k, op, core.Unknown)
	})
}
func (s *Store) Settle(ctx context.Context, k core.Scope, op string, state core.EffectState, actual core.Budget) error {
	if !validBudget(actual) || (state != core.Succeeded && state != core.Failed) {
		return core.ErrInvalid
	}
	return s.effectMutation(ctx, k, op, func(tx pgx.Tx, x core.Experiment, v core.Effect) error {
		return settleEffect(ctx, tx, k, op, v, state, actual)
	})
}

// releaseEffect ends an effect that sent nothing. The caller has the proof.
func releaseEffect(ctx context.Context, tx pgx.Tx, k core.Scope, op string, v core.Effect) error {
	if _, e := tx.Exec(ctx, `UPDATE experiments SET reserved_tokens=reserved_tokens-$3,reserved_micros=reserved_micros-$4 WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID, v.Request.Maximum.Tokens, v.Request.Maximum.Micros); e != nil {
		return e
	}
	return effectState(ctx, tx, k, op, core.Failed)
}
func settleEffect(ctx context.Context, tx pgx.Tx, k core.Scope, op string, v core.Effect, state core.EffectState, actual core.Budget) error {
	if v.State == core.Succeeded || v.State == core.Failed {
		if v.State == state && v.Actual == actual {
			return nil
		}
		return core.ErrConflict
	}
	if v.State != core.Dispatched && v.State != core.Unknown {
		return core.ErrConflict
	}
	m := v.Request.Maximum
	if actual.Tokens > m.Tokens || actual.Micros > m.Micros {
		return core.ErrExhausted
	}
	if _, e := tx.Exec(ctx, "UPDATE experiments SET reserved_tokens=reserved_tokens-$3,reserved_micros=reserved_micros-$4,used_tokens=used_tokens+$5,used_micros=used_micros+$6 WHERE org=$1 AND id=$2", k.OrganizationID, k.ExperimentID, m.Tokens, m.Micros, actual.Tokens, actual.Micros); e != nil {
		return e
	}
	if _, e := tx.Exec(ctx, "UPDATE effects SET actual_tokens=$4,actual_micros=$5 WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, op, actual.Tokens, actual.Micros); e != nil {
		return e
	}
	return effectState(ctx, tx, k, op, state)
}
