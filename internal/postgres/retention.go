package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
	"math"
	"time"
)

func (s *Store) retentionNow() time.Time {
	if s.retentionClock != nil {
		return s.retentionClock().UTC().Truncate(time.Microsecond)
	}
	return time.Now().UTC().Truncate(time.Microsecond)
}
func retentionGuard(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, k core.Scope, read bool) error {
	var phase string
	e := q.QueryRow(ctx, `SELECT retention_phase FROM experiments WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID).Scan(&phase)
	if e != nil {
		return dbError(e)
	}
	return retentionAccess(phase, read)
}

func retentionAccess(phase string, read bool) error {
	switch phase {
	case "open":
		return nil
	case "closing", "closed":
		if read {
			return nil
		}
		return core.ErrDenied
	default:
		return core.ErrExpired
	}
}
func (s *Store) Retention(ctx context.Context, k core.Scope) (core.RetentionStatus, error) {
	st := core.RetentionStatus{Version: 1, Scope: "application_sql_s3", PinState: "none", ReplayReason: "not_closed"}
	if !validScope(k) {
		return st, core.ErrInvalid
	}
	e := s.pool.QueryRow(ctx, `SELECT e.retention_phase,r.closed_at FROM experiments e LEFT JOIN run_retention r ON r.org=e.org AND r.run=e.id WHERE e.org=$1 AND e.id=$2`, k.OrganizationID, k.ExperimentID).Scan(&st.Phase, &st.ClosedAt)
	if e != nil {
		return st, dbError(e)
	}
	if st.ClosedAt != nil {
		*st.ClosedAt = st.ClosedAt.UTC()
	}
	// No code checks the manifest here, so replay_available means only a closed phase.
	st.ReplayAvailable = st.Phase == "closed"
	if st.ReplayAvailable {
		st.ReplayReason = "available"
	}
	return st, nil
}
func quiescent(ctx context.Context, tx pgx.Tx, k core.Scope, x core.Experiment) error {
	if !x.Fenced || x.Reserved != (core.Budget{}) {
		return core.ErrDenied
	}
	var blocked bool
	if e := tx.QueryRow(ctx, `SELECT EXISTS(
 SELECT 1 FROM runtime_attempts WHERE org=$1 AND run=$2 AND NOT released
 UNION ALL SELECT 1 FROM outbox WHERE org=$1 AND run=$2
 UNION ALL SELECT 1 FROM commands WHERE org=$1 AND run=$2 AND state!='completed' AND kind NOT IN ('close_for_retention','pin_evidence')
 UNION ALL SELECT 1 FROM effects WHERE org=$1 AND run=$2 AND state IN ('reserved','dispatched','unknown')
 UNION ALL SELECT 1 FROM runtime_attempts WHERE org=$1 AND run=$2 AND cleanup!='confirmed'
 UNION ALL SELECT 1 FROM gateway_attempts WHERE org=$1 AND run=$2 AND (state!='result' OR result IS NULL)
 UNION ALL SELECT 1 FROM model_operations WHERE org=$1 AND run=$2 AND state!='terminal'
 UNION ALL SELECT 1 FROM model_reconcile_schedule WHERE org=$1 AND run=$2
 UNION ALL SELECT 1 FROM proposed_actions WHERE org=$1 AND run=$2 AND state='pending'
 UNION ALL SELECT 1 FROM artifact_receipt_schedule WHERE org=$1 AND run=$2
 UNION ALL SELECT 1 FROM artifact_publications WHERE org=$1 AND run=$2 AND state NOT IN ('published','cleaned')
 UNION ALL SELECT 1 FROM input_ingests WHERE org=$1 AND run=$2 AND state NOT IN ('ready','cleaned')
 UNION ALL SELECT 1 FROM agent_activations WHERE org=$1 AND run=$2 AND state IN ('pending','active')
 UNION ALL SELECT 1 FROM agent_wakeups WHERE org=$1 AND run=$2
 UNION ALL SELECT 1 FROM agent_states WHERE org=$1 AND run=$2 AND active_generation IS NOT NULL AND status NOT IN ('blocked','finished'))`, k.OrganizationID, k.ExperimentID).Scan(&blocked); e != nil {
		return e
	}
	if blocked {
		return core.ErrDenied
	}
	return nil
}
func (s *Store) acceptRetention(ctx context.Context, k core.Scope, c core.Command) (out core.Receipt, err error) {
	// The close command accepts one exact object with optional JSON whitespace.
	var compact bytes.Buffer
	if json.Compact(&compact, c.Payload) != nil {
		return out, core.ErrInvalid
	}
	if c.Kind != core.CommandCloseRetention || !validID(c.OperationID) || !validID(c.IdempotencyKey) || c.ExpectedRevision == 0 || !revision(c.ExpectedRevision) || !bytes.Equal(compact.Bytes(), []byte(`{"version":1}`)) {
		return out, core.ErrInvalid
	}
	err = s.mutateLifecycle(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		if e := retentionGuard(ctx, tx, k, true); e != nil {
			return e
		}
		old, r, e := commandRow(tx.QueryRow(ctx, "SELECT "+commandFields+" FROM commands WHERE org=$1 AND run=$2 AND (operation=$3 OR idempotency=$4)", k.OrganizationID, k.ExperimentID, c.OperationID, c.IdempotencyKey))
		if e == nil {
			if old.OperationID != c.OperationID || old.IdempotencyKey != c.IdempotencyKey || old.Kind != c.Kind || old.ExpectedRevision != c.ExpectedRevision || !bytes.Equal(old.Payload, c.Payload) {
				return core.ErrConflict
			}
			out = r
			return nil
		}
		if !errors.Is(e, core.ErrNotFound) {
			return e
		}
		if x.Revision != c.ExpectedRevision {
			return core.ErrConflict
		}
		if x.Revision == math.MaxInt64 {
			return core.ErrExhausted
		}
		var phase string
		if e = tx.QueryRow(ctx, `SELECT retention_phase FROM experiments WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID).Scan(&phase); e != nil {
			return e
		}
		effect := "retention/closing"
		if phase != "open" {
			return core.ErrDenied
		}
		if e = s.releaseUnsent(ctx, tx, k, &x); e != nil {
			return e
		}
		if e = quiescent(ctx, tx, k, x); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, `INSERT INTO run_retention(org,run,close_operation,next_at) VALUES($1,$2,$3,$4)`, k.OrganizationID, k.ExperimentID, c.OperationID, s.retentionNow()); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, `UPDATE experiments SET retention_phase='closing' WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID); e != nil {
			return e
		}
		out = core.Receipt{OperationID: c.OperationID, Revision: x.Revision + 1, State: core.Accepted, PolicyEffect: effect}
		if _, e = tx.Exec(ctx, `INSERT INTO commands(org,run,operation,idempotency,kind,expected,payload,revision,state,policy_effect) VALUES($1,$2,$3,$4,$5,$6,$7,$8,'accepted',$9)`, k.OrganizationID, k.ExperimentID, c.OperationID, c.IdempotencyKey, c.Kind, c.ExpectedRevision, c.Payload, out.Revision, effect); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, `UPDATE experiments SET revision=$3 WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID, out.Revision); e != nil {
			return e
		}
		return event(ctx, tx, k, "accepted", c.OperationID)
	})
	return
}

func (s *Store) contentGuard(ctx context.Context, k core.Scope) error {
	return s.checkRetainedContent(ctx, k, 0, nil)
}
func (s *Store) contentFailure(_ context.Context, _ core.Scope, _ string) error {
	return errors.Join(core.ErrConflict, core.ErrContentUnavailable)
}
