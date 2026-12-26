package postgres

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
)

func (s *Store) Agents(ctx context.Context, k core.Scope, p core.PageRequest) (execution.AgentPage, error) {
	out := execution.AgentPage{Items: []execution.AgentSummary{}}
	if !validScope(k) || p.Limit < 1 || p.Limit > 100 || p.Cursor != "" && !program.SafeID(p.Cursor) {
		return out, core.ErrInvalid
	}
	if _, e := s.Get(ctx, k); e != nil {
		return out, e
	}
	rows, e := s.pool.Query(ctx, `SELECT a.agent,a.program_version,CASE WHEN e.paused AND a.consumed_cursor<a.next_sequence AND a.status NOT IN ('blocked','finished') THEN 'held' ELSE a.status END,a.reason,a.state_version,a.consumed_cursor,a.observed_revision FROM agent_states a JOIN experiments e ON e.org=a.org AND e.id=a.run WHERE a.org=$1 AND a.run=$2 AND a.agent>$3 ORDER BY a.agent LIMIT $4`, k.OrganizationID, k.ExperimentID, p.Cursor, p.Limit+1)
	if e != nil {
		return out, e
	}
	out.Items, e = pgx.AppendRows(out.Items, rows, pgx.RowToStructByPos[execution.AgentSummary])
	if len(out.Items) > p.Limit {
		out.Items = out.Items[:p.Limit]
		out.Next = out.Items[p.Limit-1].ID
	}
	return out, e
}
