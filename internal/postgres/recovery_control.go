package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/jackc/pgx/v5"
	"time"
)

var fenceCoverage = []string{"database_writers", "temporal_workers", "runtime_create", "runner_execute", "gateway_invoke", "model_count", "model_new", "surviving_calls"}

func covers(v recovery.Evidence, required []string) bool {
	for _, want := range required {
		found := false
		for _, got := range v.Coverage {
			if got == want {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}
func (s *Store) protectedEvidence(ref, kind string, k core.Scope, agent, attempt, state string, now time.Time) (recovery.Evidence, error) {
	a := s.activation()
	if a == nil {
		return recovery.Evidence{}, core.ErrDenied
	}
	for _, v := range a.Evidence {
		if v.Reference == ref {
			if v.Kind != kind || v.Scope != k || v.Agent != agent || v.Attempt != attempt || v.State != state || !now.Before(v.ExpiresAt) {
				return v, core.ErrDenied
			}
			return v, nil
		}
	}
	return recovery.Evidence{}, core.ErrDenied
}
func (s *Store) recoveryBinding(ctx context.Context, tx pgx.Tx, epoch uint64) (v recovery.State, e error) {
	a := s.activation()
	if a == nil {
		return v, core.ErrDenied
	}
	e = tx.QueryRow(ctx, `SELECT epoch,deployment,admission_namespace,held,reason,generation FROM recovery_authority WHERE singleton FOR SHARE`).Scan(&v.Epoch, &v.Deployment, &v.Namespace, &v.Held, &v.Reason, &v.Generation)
	if e == nil && (v.Epoch != epoch || v.Epoch != a.Epoch || v.Deployment != a.Deployment || v.Namespace != a.Namespace) {
		e = core.ErrConflict
	}
	return
}

// ChangeRecovery pins the exact protected evidence with the stable receipt in
// the same transaction as its narrow mutation. No external I/O under SQL locks.
func (s *Store) ChangeRecovery(ctx context.Context, actor string, c recovery.Command) (out recovery.Receipt, err error) {
	if !validID(actor) || !program.SafeID(c.OperationID) || !program.SafeID(c.IdempotencyKey) || c.ExpectedEpoch == 0 || c.ExpectedGeneration == 0 || c.Reason == "" || len(c.Reason) > 2048 {
		return out, core.ErrInvalid
	}
	raw, _ := json.Marshal(struct {
		Actor   string
		Command recovery.Command
	}{actor, c})
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return out, e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	global := c.Action == "hold" || c.Action == "clear"
	if global {
		if c.Scope != (core.Scope{}) || c.Agent != "" || c.ID != "" || c.Attempt != "" || c.ExpectedState != "" || c.Allowance != 0 {
			return out, core.ErrInvalid
		}
		if _, e = tx.Exec(ctx, `SELECT epoch FROM recovery_authority WHERE singleton FOR UPDATE`); e != nil {
			return out, e
		}
	} else {
		if !validScope(c.Scope) || !program.SafeID(c.Attempt) || c.ExpectedState == "" {
			return out, core.ErrInvalid
		}
		if _, e = scanExperiment(tx.QueryRow(ctx, "SELECT "+fields+" FROM experiments WHERE org=$1 AND id=$2 FOR UPDATE", c.Scope.OrganizationID, c.Scope.ExperimentID)); e != nil {
			return out, e
		}
	}
	var old, b []byte
	e = tx.QueryRow(ctx, `SELECT request,receipt FROM recovery_commands WHERE operation=$1 OR idempotency=$2`, c.OperationID, c.IdempotencyKey).Scan(&old, &b)
	if e == nil {
		if !bytes.Equal(old, raw) {
			return out, core.ErrConflict
		}
		e = json.Unmarshal(b, &out)
		return out, e
	}
	if !errors.Is(e, pgx.ErrNoRows) {
		return out, e
	}
	if !global {
		if e = retentionGuard(ctx, tx, c.Scope, false); e != nil {
			return out, e
		}
	}
	authority, e := s.recoveryBinding(ctx, tx, c.ExpectedEpoch)
	if e != nil {
		return out, e
	}
	if authority.Generation != c.ExpectedGeneration {
		return out, core.ErrConflict
	}
	var now time.Time
	if e = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); e != nil {
		return out, e
	}
	var evidence recovery.Evidence
	if c.Action != "hold" {
		kind := "repair"
		switch c.Action {
		case "clear":
			kind = "fence"
		case "release_undispatched":
			kind = "never_dispatched"
		case "runtime_settle":
			kind = "adapter_result"
		case "model_settle_maximum":
			kind = "maximum_liability"
		}
		evidence, e = s.protectedEvidence(c.EvidenceReference, kind, c.Scope, c.Agent, c.Attempt, c.ExpectedState, now)
		if e != nil {
			return out, e
		}
	}
	if c.Action != "hold" && evidence.Generation != c.ExpectedGeneration {
		return out, core.ErrDenied
	}
	switch c.Action {
	case "hold", "clear":
		if c.Action == "clear" && !covers(evidence, fenceCoverage) {
			return out, core.ErrDenied
		}
		_, e = tx.Exec(ctx, `UPDATE recovery_authority SET held=$1,reason=$2,generation=generation+1 WHERE singleton`, c.Action == "hold", c.Reason)
	case "release_undispatched":
		e = s.releaseUndispatched(ctx, tx, c, evidence, authority)
	case "runtime_reconcile", "runtime_rearm", "model_reconcile", "model_rearm":
		e = s.rearmOriginal(ctx, tx, c, evidence)
	case "runtime_settle":
		e = s.settleOriginalRuntime(ctx, tx, c, evidence)
	case "model_settle_maximum":
		e = settleModelMaximum(ctx, tx, c, evidence, now)
	default:
		return out, core.ErrInvalid
	}
	if e != nil {
		return out, e
	}
	out = recovery.Receipt{Generation: authority.Generation, OperationID: c.OperationID, Action: c.Action, Actor: actor, Epoch: authority.Epoch, State: "completed", Allowance: c.Allowance, RecordedAt: now}
	if global {
		out.Generation++
	}
	if c.Allowance > 0 {
		out.State = "accepted"
	}
	b, _ = json.Marshal(out)
	proof, _ := json.Marshal(evidence)
	_, e = tx.Exec(ctx, `INSERT INTO recovery_commands(operation,idempotency,request,receipt,evidence) VALUES($1,$2,$3,$4,$5)`, c.OperationID, c.IdempotencyKey, raw, b, proof)
	if e != nil {
		return out, dbError(e)
	}
	return out, tx.Commit(ctx)
}
func (s *Store) releaseUndispatched(ctx context.Context, tx pgx.Tx, c recovery.Command, p recovery.Evidence, a recovery.State) error {
	if c.Allowance != 0 || c.ExpectedState != "reserved" || c.Agent != "" || c.ID != "" {
		return core.ErrInvalid
	}
	if !covers(p, fenceCoverage) {
		return core.ErrDenied
	}
	var epoch uint64
	if e := tx.QueryRow(ctx, `SELECT epoch FROM recovery_scopes WHERE org=$1 AND run=$2`, c.Scope.OrganizationID, c.Scope.ExperimentID).Scan(&epoch); e != nil || epoch != a.Epoch {
		return core.ErrDenied
	}
	v, e := effectRow(tx.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt))
	if e != nil {
		return e
	}
	if v.State != core.Reserved || program.Digest(v.Request.Payload) != p.Digest {
		return core.ErrConflict
	}
	// Generic-only release never removes physical owners or model/gateway holds.
	var associated bool
	if e = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM runtime_attempts WHERE org=$1 AND run=$2 AND attempt=$3) OR EXISTS(SELECT 1 FROM gateway_attempts WHERE org=$1 AND run=$2 AND 'gateway-'||action=$3) OR EXISTS(SELECT 1 FROM model_operations WHERE org=$1 AND run=$2 AND operation=$3)`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt).Scan(&associated); e != nil {
		return e
	}
	if associated {
		return core.ErrDenied
	}
	if _, e = tx.Exec(ctx, `UPDATE experiments SET reserved_tokens=reserved_tokens-$3,reserved_micros=reserved_micros-$4 WHERE org=$1 AND id=$2`, c.Scope.OrganizationID, c.Scope.ExperimentID, v.Request.Maximum.Tokens, v.Request.Maximum.Micros); e != nil {
		return e
	}
	return effectState(ctx, tx, c.Scope, c.Attempt, core.Failed)
}
