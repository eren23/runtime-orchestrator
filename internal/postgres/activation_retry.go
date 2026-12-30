package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
)

// RetryAgent explicitly supersedes only a proven blocked activation. It never
// infers termination from a timeout and never resets state, cursor or counters.
func (s *Store) RetryAgent(ctx context.Context, k core.Scope, agent string, r execution.Retry) (execution.Receipt, error) {
	var receipt execution.Receipt
	if e := r.Validate(); e != nil {
		return receipt, e
	}
	if !program.SafeID(agent) {
		return receipt, core.ErrInvalid
	}
	raw, _ := json.Marshal(r)
	e := s.shared(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		var active, counter, route uint64
		var status, cell string
		e := tx.QueryRow(ctx, `SELECT COALESCE(active_generation,0),activation_counter,status,cell_id,routing_generation FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3 FOR UPDATE`, k.OrganizationID, k.ExperimentID, agent).Scan(&active, &counter, &status, &cell, &route)
		if e != nil {
			return dbError(e)
		}
		var old, b []byte
		e = tx.QueryRow(ctx, `SELECT request,receipt FROM execution_retries WHERE org=$1 AND run=$2 AND agent=$3 AND (operation=$4 OR idempotency=$5)`, k.OrganizationID, k.ExperimentID, agent, r.OperationID, r.IdempotencyKey).Scan(&old, &b)
		if e == nil {
			if !bytes.Equal(old, raw) {
				return core.ErrConflict
			}
			return json.Unmarshal(b, &receipt)
		}
		if !errors.Is(e, pgx.ErrNoRows) {
			return e
		}
		// A retry has a new decision ID, so it runs the current step again. A step in a sandbox must have no attempt then.
		var started bool
		if e = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM runtime_attempts r JOIN agent_states a USING(org,run,agent) WHERE r.org=$1 AND r.run=$2 AND r.agent=$3 AND r.cursor=a.consumed_cursor)`, k.OrganizationID, k.ExperimentID, agent).Scan(&started); e != nil {
			return e
		}
		if started {
			return core.ErrDenied
		}
		if e = s.freshAuthority(ctx, tx, k, false); e != nil {
			return e
		}
		if x.Fenced || x.Paused {
			return core.ErrDenied
		}
		if x.Revision != r.ExpectedRevision || active != r.ExpectedGeneration || status != "blocked" {
			return core.ErrConflict
		}
		_, deadline, now, e := limits(ctx, tx, k)
		if e != nil {
			return e
		}
		if !now.Before(deadline) {
			return core.ErrExhausted
		}
		a := execution.Activation{Scope: k, AgentID: agent, Generation: counter + 1, CellID: cell, RoutingGeneration: route}
		versionNumber, e := registrationProgressVersion(ctx, tx, k, agent)
		if e != nil {
			return e
		}
		a.ProgressVersion = versionNumber
		a.SchedulingVersion = 1
		a.Seal()
		intent, _ := json.Marshal(a)
		var state string
		e = tx.QueryRow(ctx, `SELECT state FROM agent_activations WHERE org=$1 AND run=$2 AND agent=$3 AND generation=$4`, k.OrganizationID, k.ExperimentID, agent, active).Scan(&state)
		if e != nil {
			return e
		}
		if state != "blocked" {
			return core.ErrConflict
		}
		_, e = tx.Exec(ctx, `INSERT INTO agent_activations(org,run,agent,generation,intent,state,cell_id,routing_generation) VALUES($1,$2,$3,$4,$5,'pending',$6,$7)`, k.OrganizationID, k.ExperimentID, agent, a.Generation, intent, cell, route)
		if e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `INSERT INTO agent_wakeups(org,run,agent,activation,cell_id,routing_generation) VALUES($1,$2,$3,$4,$5,$6)`, k.OrganizationID, k.ExperimentID, agent, a.Generation, cell, route)
		if e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `UPDATE agent_states SET active_generation=$4,activation_counter=$4,activation_generation=$4,status='active',reason='' WHERE org=$1 AND run=$2 AND agent=$3`, k.OrganizationID, k.ExperimentID, agent, a.Generation)
		if e != nil {
			return e
		}
		receipt = execution.Receipt{Namespace: "retries", ID: r.OperationID, AgentID: agent, State: "accepted", Generation: a.Generation}
		b, _ = json.Marshal(receipt)
		_, e = tx.Exec(ctx, `INSERT INTO execution_retries(org,run,agent,operation,idempotency,request,receipt) VALUES($1,$2,$3,$4,$5,$6,$7)`, k.OrganizationID, k.ExperimentID, agent, r.OperationID, r.IdempotencyKey, raw, b)
		return e
	})
	return receipt, e
}

// DrainBlockedRetries sends at most one automatic retry, for the oldest due activation that a workflow blocked
// as progression_failed. It observes no service. It acts on a committed blocked row, the same proof as the
// manual route, and all eligibility stays in RetryAgent. check_at is the lease: after a lost reply, a conflict
// or a dead worker the row comes back in 30 s, and the same identity gets the stored receipt. A row of a paused run
// waits for the resume. An agent gets at most three automatic retries for the life of its run.
func (s *Store) DrainBlockedRetries(ctx context.Context) error {
	var k core.Scope
	var agent string
	var generation uint64
	e := s.pool.QueryRow(ctx, `SELECT a.org,a.run,a.agent,a.generation FROM agent_activations a JOIN experiments e ON e.org=a.org AND e.id=a.run WHERE e.retention_phase='open' AND (NOT e.paused OR e.fenced) AND a.cell_id=$1 AND a.routing_generation=$2 AND a.state='blocked' AND a.reason='progression_failed' AND a.check_at<'infinity' AND a.check_at<clock_timestamp() ORDER BY a.check_at LIMIT 1`, s.cell, s.generation).Scan(&k.OrganizationID, &k.ExperimentID, &agent, &generation)
	if e != nil {
		return dbError(e)
	}
	// ponytail: no SKIP LOCKED. Two maintenance replicas can read the same row, and the second one ends its pass.
	// The plane of campaign/plane.sh runs one replica. Read 8 candidates and try each, as ClaimActivation does, for more replicas.
	// The read comes before the fenced claim. A command that holds the run row then delays the claim, and
	// RetryAgent under its own lock refuses the old revision as a conflict.
	var revision uint64
	var sent int
	var current bool
	if e = s.pool.QueryRow(ctx, `SELECT x.revision,(SELECT count(*) FROM execution_retries r WHERE r.org=x.org AND r.run=x.id AND r.agent=$3 AND r.operation LIKE 'auto-retry-%'),COALESCE((SELECT g.active_generation=$4 AND g.status='blocked' FROM agent_states g WHERE g.org=x.org AND g.run=x.id AND g.agent=$3),false) FROM experiments x WHERE x.org=$1 AND x.id=$2`, k.OrganizationID, k.ExperimentID, agent, generation).Scan(&revision, &sent, &current); e != nil {
		return e
	}
	e = s.shared(ctx, k, func(tx pgx.Tx, _ core.Experiment) error {
		var claimed uint64
		e := tx.QueryRow(ctx, `UPDATE agent_activations SET check_at=clock_timestamp()+interval '30 seconds' WHERE org=$1 AND run=$2 AND agent=$3 AND generation=$4 AND cell_id=$5 AND routing_generation=$6 AND state='blocked' AND reason='progression_failed' AND check_at<'infinity' AND check_at<clock_timestamp() RETURNING generation`, k.OrganizationID, k.ExperimentID, agent, generation, s.cell, s.generation).Scan(&claimed)
		return dbError(e)
	})
	if e != nil {
		return e
	}
	// A row of a generation that is not the active blocked generation ends with no call.
	if current && sent < 3 {
		id := fmt.Sprintf("auto-retry-%d", generation)
		_, e = s.RetryAgent(ctx, k, agent, execution.Retry{Version: 1, OperationID: id, IdempotencyKey: id, ExpectedRevision: revision, ExpectedGeneration: generation})
		// A conflict is a change of the run or of the agent after the read above. It does not end the row.
		// The lease brings the row back, and the next pass reads again.
		refused := false
		for _, end := range []error{core.ErrDenied, core.ErrExhausted, core.ErrInvalid, core.ErrNotFound, core.ErrExpired} {
			refused = refused || errors.Is(e, end)
		}
		if e != nil && !refused {
			return e
		}
	}
	// The automatic path of this block ends here: accepted, refused, limit used, or not the active blocked
	// generation. The manual route stays.
	// The value infinity also takes the row out of the partial index, so an idle pass reads no ended row.
	// ponytail: a row of a run that closed while blocked stays in that index, and the read skips it by the join.
	// A write at close time removes it, if a scan of many closed runs shows up in a profile.
	return s.shared(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		if x.Paused && !x.Fenced {
			return nil // The pause came after the read. The row comes back after the resume.
		}
		_, e := tx.Exec(ctx, `UPDATE agent_activations SET check_at='infinity' WHERE org=$1 AND run=$2 AND agent=$3 AND generation=$4`, k.OrganizationID, k.ExperimentID, agent, generation)
		return e
	})
}
