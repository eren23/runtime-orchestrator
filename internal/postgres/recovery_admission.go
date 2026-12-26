package postgres

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
)

// Bind only in the original admission transaction, under freshAuthority's shared
// singleton lock. ON CONFLICT never renews a suspended admission.
func bindRecoveryAdmission(ctx context.Context, tx pgx.Tx, k core.Scope, kind, agent, id string) error {
	_, e := tx.Exec(ctx, `INSERT INTO recovery_admissions(org,run,kind,agent,identity,generation) SELECT $1,$2,$3,$4,$5,generation FROM recovery_authority WHERE singleton ON CONFLICT DO NOTHING`, k.OrganizationID, k.ExperimentID, kind, agent, id)
	return e
}
func (s *Store) admissionAuthority(ctx context.Context, tx pgx.Tx, k core.Scope, kind, agent, id string) (uint64, error) {
	if e := s.freshAuthority(ctx, tx, k, false); e != nil {
		return 0, e
	}
	var generation uint64
	e := tx.QueryRow(ctx, `SELECT a.generation FROM recovery_admissions a JOIN recovery_authority r ON r.singleton AND r.generation=a.generation WHERE a.org=$1 AND a.run=$2 AND a.kind=$3 AND a.agent=$4 AND a.identity=$5`, k.OrganizationID, k.ExperimentID, kind, agent, id).Scan(&generation)
	if e == pgx.ErrNoRows {
		return 0, core.ErrDenied
	}
	return generation, e
}
func (s *Store) grantAuthority(ctx context.Context, tx pgx.Tx, k core.Scope, agent, decision string) error {
	// Optional legacy policy rows do not define recovery freshness. A present
	// recovery grant always wins, including a stale one: never fall through.
	var exists bool
	if e := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM recovery_admissions WHERE org=$1 AND run=$2 AND agent=$3 AND kind='grant' AND identity=$4)`, k.OrganizationID, k.ExperimentID, agent, decision).Scan(&exists); e != nil {
		return e
	}
	kind, id := "program", agent
	if exists {
		kind, id = "grant", decision
	}
	_, e := s.admissionAuthority(ctx, tx, k, kind, agent, id)
	return e
}
func (s *Store) checkGrantFresh(ctx context.Context, k core.Scope, agent, decision string) error {
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if e = s.grantAuthority(ctx, tx, k, agent, decision); e != nil {
		return e
	}
	return tx.Commit(ctx)
}
func (s *Store) actionAuthority(ctx context.Context, tx pgx.Tx, k core.Scope, agent, action string) error {
	var decision string
	if e := tx.QueryRow(ctx, `SELECT decision FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, k.OrganizationID, k.ExperimentID, agent, action).Scan(&decision); e != nil {
		return dbError(e)
	}
	return s.grantAuthority(ctx, tx, k, agent, decision)
}
func (s *Store) checkActionFresh(ctx context.Context, k core.Scope, agent, action string) error {
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if e = s.actionAuthority(ctx, tx, k, agent, action); e != nil {
		return e
	}
	return tx.Commit(ctx)
}
func (s *Store) checkAdmissionFresh(ctx context.Context, k core.Scope, kind, agent, id string, expected uint64) error {
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	generation, e := s.admissionAuthority(ctx, tx, k, kind, agent, id)
	if e != nil {
		return e
	}
	if expected != 0 && expected != generation {
		return core.ErrDenied
	}
	return tx.Commit(ctx)
}
