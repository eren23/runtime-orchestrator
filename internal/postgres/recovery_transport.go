package postgres

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
	"time"
)

// A shared runner HMAC/model credential cannot selectively revoke paid writes.
// During hold or on an old restored scope, require a protected record of the
// independently constrained process/network/credential recovery capability.
// This gate does not itself implement or claim that external restriction.
func (s *Store) originalTransport(ctx context.Context, k core.Scope, agent, attempt, state, digest, capability string) error {
	_, e := s.originalTransportUntil(ctx, k, agent, attempt, state, digest, capability)
	return e
}

// Return the exact consumed proof cutoff as immutable data. An open matching
// recovery scope needs no additional proof lease (zero), not a renewed lease.
func (s *Store) originalTransportUntil(ctx context.Context, k core.Scope, agent, attempt, state, digest, capability string) (time.Time, error) {
	return s.transportUntil(ctx, func(tx pgx.Tx) (ns string, e error) {
		e = tx.QueryRow(ctx, `SELECT COALESCE((SELECT namespace FROM recovery_scopes WHERE org=$1 AND run=$2),'')`, k.OrganizationID, k.ExperimentID).Scan(&ns)
		return
	}, k, agent, attempt, state, digest, capability)
}

// poolTransport is the same gate for a pool pod. The namespace comes from its row. A proof names the pod ID as its
// attempt and its digest, the state "pool", and no scope.
func (s *Store) poolTransport(ctx context.Context, id, namespace string) error {
	_, e := s.transportUntil(ctx, func(pgx.Tx) (string, error) { return namespace, nil }, core.Scope{}, "", id, "pool", id, "runtime_cleanup")
	return e
}

func (s *Store) transportUntil(ctx context.Context, scope func(pgx.Tx) (string, error), k core.Scope, agent, attempt, state, digest, capability string) (time.Time, error) {
	a := s.activation()
	if a == nil {
		return time.Time{}, core.ErrDenied
	}
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return time.Time{}, e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	v, e := s.recoveryBinding(ctx, tx, a.Epoch)
	if e != nil {
		return time.Time{}, e
	}
	ns, e := scope(tx)
	if e != nil {
		return time.Time{}, e
	}
	if !v.Held && v.Namespace == ns {
		return time.Time{}, tx.Commit(ctx)
	}
	var now time.Time
	if e = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); e != nil {
		return time.Time{}, e
	}
	for _, proof := range a.Evidence {
		if proof.Kind == "recovery_transport" && proof.Generation == v.Generation && proof.Scope == k && proof.Agent == agent && proof.Attempt == attempt && proof.State == state && proof.Digest == digest && now.Before(proof.ExpiresAt) && covers(proof, fenceCoverage) && covers(proof, []string{capability}) {
			return proof.ExpiresAt, tx.Commit(ctx)
		}
	}
	return time.Time{}, core.ErrDenied
}
