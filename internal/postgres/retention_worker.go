package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
	"time"
)

type retentionClaim struct {
	k          core.Scope
	generation uint64
}

// DrainRetention starts pages in the first second of the maintenance call. The rest of the call time is for the last page.
// Each page has a separate claim and transaction. Stop if no run is due.
func (s *Store) DrainRetention(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	for {
		progress, err := s.drainRetentionPage(ctx)
		if err != nil || !progress || time.Since(start) >= time.Second {
			return err
		}
	}
}

func (s *Store) drainRetentionPage(ctx context.Context) (bool, error) {
	now := s.retentionNow()
	var c retentionClaim
	e := s.pool.QueryRow(ctx, `UPDATE run_retention SET generation=generation+1,busy_until=$1::timestamptz+interval '10 seconds',attempts=attempts+1 WHERE (org,run)=(SELECT r.org,r.run FROM run_retention r JOIN experiments e ON e.org=r.org AND e.id=r.run WHERE e.retention_phase='closing' AND r.attempts<16 AND r.next_at<=$1 AND r.busy_until<=$1 AND e.cell_id=$2 AND e.routing_generation=$3 ORDER BY r.next_at,r.org,r.run LIMIT 1 FOR UPDATE OF r SKIP LOCKED) RETURNING org,run,generation`, now, s.cell, s.generation).Scan(&c.k.OrganizationID, &c.k.ExperimentID, &c.generation)
	if errors.Is(e, pgx.ErrNoRows) {
		return false, nil
	}

	if e != nil {
		return false, e
	}
	e = s.progressRetention(ctx, c)
	release, stop := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer stop()
	if e != nil {
		_, _ = s.pool.Exec(release, `UPDATE run_retention SET busy_until='-infinity',next_at=CASE WHEN attempts>=16 THEN 'infinity'::timestamptz ELSE $4::timestamptz+interval '2 seconds' END,replay_reason='unavailable' WHERE org=$1 AND run=$2 AND generation=$3`, c.k.OrganizationID, c.k.ExperimentID, c.generation, now)
		return false, e
	}
	_, e = s.pool.Exec(release, `UPDATE run_retention SET busy_until='-infinity',attempts=0 WHERE org=$1 AND run=$2 AND generation=$3`, c.k.OrganizationID, c.k.ExperimentID, c.generation)
	return true, e
}

func (s *Store) progressRetention(ctx context.Context, c retentionClaim) error {
	return s.mutateLifecycle(ctx, c.k, func(tx pgx.Tx, x core.Experiment) error {
		var phase string
		var generation uint64
		var index int
		var cursor []string
		if e := tx.QueryRow(ctx, `SELECT e.retention_phase,r.generation,r.table_index,r.cursor FROM run_retention r JOIN experiments e ON e.org=r.org AND e.id=r.run WHERE r.org=$1 AND r.run=$2 FOR UPDATE OF r`, c.k.OrganizationID, c.k.ExperimentID).Scan(&phase, &generation, &index, &cursor); e != nil {
			return e
		}
		if generation != c.generation || phase != "closing" {
			return core.ErrConflict
		}
		if e := quiescent(ctx, tx, c.k, x); e != nil {
			return e
		}
		return s.manifestBatch(ctx, tx, c.k, index, cursor)
	})
}
