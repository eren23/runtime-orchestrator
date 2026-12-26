package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
	"time"
)

// ValidateRoute never changes ownership. Handoff requires a future fenced protocol.
func (s *Store) ValidateRoute(ctx context.Context, k core.Scope, cell string, generation uint64) error {
	if !validScope(k) || !validID(cell) || generation == 0 || !revision(generation) {
		return core.ErrInvalid
	}
	if e := retentionGuard(ctx, s.pool, k, false); e != nil {
		return e
	}
	var got string
	var gen uint64
	e := s.pool.QueryRow(ctx, "SELECT cell_id,routing_generation FROM experiments WHERE org=$1 AND id=$2", k.OrganizationID, k.ExperimentID).Scan(&got, &gen)
	if e != nil {
		return dbError(e)
	}
	if got != cell || gen != generation {
		return core.ErrConflict
	}
	return nil
}

// Routed restricts claims at the indexed pending-work boundary, rather than
// leasing another cell's work then filtering it after delivery.
type Routed struct {
	*Store
	CellID            string
	RoutingGeneration uint64
}

func (s Routed) ClaimNext(ctx context.Context, owner string, now time.Time, lease time.Duration) (core.Scope, core.Claim, error) {
	if !validID(s.CellID) || s.RoutingGeneration == 0 || !revision(s.RoutingGeneration) {
		return core.Scope{}, core.Claim{}, core.ErrInvalid
	}
	s.claimMu.Lock()
	defer s.claimMu.Unlock()
	// Seek after the last admitted tenant, then wrap once. Candidate and
	// retry work is bounded without collecting every eligible tenant in memory.
	for _, comparison := range []string{">", "<="} {
		for attempts := 0; attempts < 8; attempts++ {
			var k core.Scope
			e := s.pool.QueryRow(ctx, `SELECT o.org,o.run FROM outbox o JOIN experiments e ON e.org=o.org AND e.id=o.run WHERE o.ready_at<=$1 AND e.cell_id=$2 AND e.routing_generation=$3 AND o.org`+comparison+`$4 ORDER BY o.org,o.ready_at,o.run,o.operation LIMIT 1`, now, s.CellID, s.RoutingGeneration, s.commandTenant).Scan(&k.OrganizationID, &k.ExperimentID)
			if errors.Is(e, pgx.ErrNoRows) {
				break
			}
			if e != nil {
				return k, core.Claim{}, e
			}
			c, e := s.Claim(ctx, k, owner, now, lease)
			if errors.Is(e, core.ErrNotFound) {
				continue
			}
			if e == nil {
				s.commandTenant = k.OrganizationID
			}
			return k, c, e
		}
	}

	return core.Scope{}, core.Claim{}, core.ErrNotFound
}

// OpenForCell configures only newly created experiments. Existing routes are
// validated at delivery/decision time and are never silently reassigned.
func OpenForCell(ctx context.Context, url, cell string, generation uint64) (*Store, error) {
	if !validID(cell) || generation == 0 || !revision(generation) {
		return nil, core.ErrInvalid
	}
	s, e := Open(ctx, url)
	if e != nil {
		return nil, e
	}
	s.cell = cell
	s.generation = generation
	return s, nil
}
