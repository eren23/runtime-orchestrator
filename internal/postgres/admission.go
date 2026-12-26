package postgres

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
)

// ConfigureAdmission binds an immutable finite server admission configuration.
// It admits logical identities only; it does not allocate active resources.
func (s *Store) ConfigureAdmission(ctx context.Context, maxAgents int64) error {
	if maxAgents < 1 || maxAgents > core.MaximumLimits().Agents {
		return core.ErrInvalid
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO admission_configuration(singleton,max_agents) VALUES(true,$1) ON CONFLICT DO NOTHING`, maxAgents)
	if err != nil {
		return err
	}
	var actual int64
	if err = s.pool.QueryRow(ctx, `SELECT max_agents FROM admission_configuration WHERE singleton`).Scan(&actual); err != nil {
		return err
	}
	if actual != maxAgents {
		return core.ErrConflict
	}
	return nil
}
