package postgres

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
	"time"
)

// pullCreatingCleanup makes the first cleanup pass due at once for each attempt in creating of the run,
// or of one agent when agent is not empty. After a fence or a block such an attempt cannot reach Execute.
// Its pod has no verified finalizer, so its evidence goes away with the Sandbox at the shutdown time.
// An attempt in intent with an object and a reserved effect is a claimed pool pod that never made its first
// transition. After a fence or a block it cannot make it, so it is also due at once. A dispatched attempt is not.
// It also ends the warm window of each holder of a warm pod (a pool with start "warm"): no later step can take it.
// An attempt in another state keeps its cleanup time.
func pullCreatingCleanup(ctx context.Context, tx pgx.Tx, k core.Scope, agent string) error {
	_, e := tx.Exec(ctx, `UPDATE runtime_cleanup_schedule q SET next_at=LEAST(q.next_at,clock_timestamp()) FROM runtime_attempts r WHERE q.org=$1 AND q.run=$2 AND ($3='' OR q.agent=$3) AND r.org=q.org AND r.run=q.run AND r.agent=q.agent AND r.decision=q.decision AND (r.state='creating' OR (r.state='intent' AND r.object IS NOT NULL AND EXISTS(SELECT 1 FROM effects f WHERE f.org=r.org AND f.run=r.run AND f.operation=r.attempt AND f.state='reserved')) OR (r.state='result' AND NOT r.released AND convert_from(r.placement,'UTF8')::jsonb->'Pool'->>'start'='warm'))`, k.OrganizationID, k.ExperimentID, agent)
	return e
}

// One existing attempt per pass, at most sixteen automatic reconciliation calls.
// Claim increments before I/O; a lost worker consumes that finite attempt.
func (s *Store) DrainRuntimeCleanup(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var k core.Scope
	var agent, decision string
	e := s.pool.QueryRow(ctx, `SELECT q.org,q.run,q.agent,q.decision FROM runtime_cleanup_schedule q JOIN experiments e ON e.org=q.org AND e.id=q.run WHERE e.retention_phase='open' AND q.attempts<16+q.manual_allowance AND q.next_at<=now() AND e.cell_id=$1 AND e.routing_generation=$2 ORDER BY q.next_at LIMIT 1`, s.cell, s.generation).Scan(&k.OrganizationID, &k.ExperimentID, &agent, &decision)
	if e != nil {
		return dbError(e)
	}
	// ponytail: no SKIP LOCKED, the claim takes the run lock first. The plane of campaign/plane.sh runs one.
	// For more replicas, read 8 candidates and try each, as ClaimActivation does.
	// The gap after a claim is 1, 2, 4 and 8 s, then 13 s four times, then 60 s. A pod needs three passes: delete the
	// Sandbox, see the container end (this releases the pod-limit slot) and remove the finalizer, then see the absence.
	// The first nine passes come in 67 s, as before. Claim 16 comes at 487 s, so an overload of the cluster that
	// answers `unavailable` for some minutes ends before the budget. An old budget of 158 s ended first on a real cluster.
	// The passes after an operator rearm (claim 17 and later) come 13 s apart, so a rearm ends a pod in about 26 s.
	e = s.shared(ctx, k, func(tx pgx.Tx, _ core.Experiment) error {
		var claimed string
		e := tx.QueryRow(ctx, `UPDATE runtime_cleanup_schedule q SET attempts=q.attempts+1,next_at=now()+CASE WHEN q.attempts<4 THEN interval '1 second'*power(2,q.attempts) WHEN q.attempts<8 OR q.attempts>=16 THEN interval '13 seconds' ELSE interval '60 seconds' END FROM experiments e WHERE q.org=$1 AND q.run=$2 AND q.agent=$3 AND q.decision=$4 AND q.attempts<16+q.manual_allowance AND q.next_at<=now() AND e.org=q.org AND e.id=q.run AND e.cell_id=$5 AND e.routing_generation=$6 RETURNING q.decision`, k.OrganizationID, k.ExperimentID, agent, decision, s.cell, s.generation).Scan(&claimed)
		return dbError(e)
	})
	if e != nil {
		return e
	}

	e = s.ReconcileRuntimeCleanup(ctx, k, agent, decision)
	if e == nil {
		e = s.shared(ctx, k, func(tx pgx.Tx, _ core.Experiment) error {
			_, e := tx.Exec(ctx, `DELETE FROM runtime_cleanup_schedule WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, k.OrganizationID, k.ExperimentID, agent, decision)
			return e
		})
	}
	return e
}
