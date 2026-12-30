package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

// One original operation per existing controller maintenance tick. Claims are
// durable and finite; no lease expiry or accounting read can create generation.
func (s *Store) DrainModelAccounting(ctx context.Context) error {
	ctx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	var raw []byte
	var attempt int
	e := s.pool.QueryRow(ctx, `WITH due AS (SELECT q.org,q.run,q.operation FROM model_reconcile_schedule q JOIN experiments e ON e.org=q.org AND e.id=q.run WHERE q.attempts<16+q.manual_allowance AND q.next_at<=now() AND e.cell_id=$1 AND e.routing_generation=$2 ORDER BY q.next_at LIMIT 1 FOR UPDATE OF q SKIP LOCKED), claimed AS (UPDATE model_reconcile_schedule q SET attempts=attempts+1,next_at=now()+interval '10 seconds' FROM due d WHERE q.org=d.org AND q.run=d.run AND q.operation=d.operation RETURNING q.org,q.run,q.operation,q.attempts) SELECT o.request,c.attempts FROM claimed c JOIN model_operations o ON o.org=c.org AND o.run=c.run AND o.operation=c.operation`, s.cell, s.generation).Scan(&raw, &attempt)
	if e != nil {
		return dbError(e)
	}
	var q runtimewire.GatewayRequest
	if json.Unmarshal(raw, &q) != nil {
		return core.ErrInvalid
	}
	var state string
	if e = s.pool.QueryRow(ctx, `SELECT state FROM model_operations WHERE org=$1 AND run=$2 AND operation=$3`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key).Scan(&state); e != nil {
		return e
	}
	if e = s.originalTransport(ctx, q.Scope, q.Agent, q.Key, state, program.Digest(raw), "model_lookup_only"); e != nil {
		return e
	}
	if state == "counting" {
		// Such a call ends at no cost. A restored database can have lost the change to dispatched.
		if e = s.shared(ctx, q.Scope, func(tx pgx.Tx, _ core.Experiment) error { return s.freshAuthority(ctx, tx, q.Scope, false) }); e != nil {
			return e
		}
	}
	cfg, e := s.gatewayConfig(q.Scope, &q.Proposal)
	if e != nil {
		return e
	}
	transport, ok := cfg.Transport.(integration.AccountingTransport)
	if !ok {
		return core.ErrDenied
	}
	result, e := transport.ReconcileAccounting(ctx, q, attempt == 1)
	if e != nil {
		return e
	}
	if result.Key != q.Key || result.Digest != q.Digest || len(result.Response) > 16384 || !json.Valid(result.Response) || !validBudget(result.Usage) {
		return core.ErrInvalid
	}
	// The money is settled first, in its own transaction. No state of an agent can undo it.
	if e = s.Settle(ctx, q.Scope, q.Key, core.Succeeded, result.Usage); e != nil {
		return e
	}
	return s.mutate(ctx, q.Scope, func(tx pgx.Tx, x core.Experiment) error {
		return s.closeModelAccounting(ctx, tx, x, q, result)
	})
}

// closeModelAccounting keeps the accounting result of an operation, ends its action if it is still pending, and removes
// its schedule, in the transaction of the caller. An action that the worker ended keeps its end.
// The operator settlement of recovery_repairs.go uses it too.
func (s *Store) closeModelAccounting(ctx context.Context, tx pgx.Tx, x core.Experiment, q runtimewire.GatewayRequest, result runtimewire.GatewayResult) error {
	b, _ := json.Marshal(result)
	if _, e := tx.Exec(ctx, `UPDATE gateway_attempts SET state='result',result=$5 WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4 AND result IS NULL`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Agent, q.Action, b); e != nil {
		return e
	}
	if e := s.deliverModel(ctx, tx, x, q, result.Response); e != nil {
		return e
	}
	_, e := tx.Exec(ctx, `DELETE FROM model_reconcile_schedule WHERE org=$1 AND run=$2 AND operation=$3`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key)
	return e
}
