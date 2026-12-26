package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
	"time"
)

type activationState string

const (
	activationClosed  activationState = "closed"
	activationBlocked activationState = "blocked"
)

func (s activationState) terminal() bool { return s == activationClosed || s == activationBlocked }

func activationRow(ctx context.Context, tx pgx.Tx, a execution.Activation) (execution.Agent, activationState, error) {
	var g execution.Agent
	var state activationState
	var raw []byte
	if e := a.Validate(); e != nil {
		return g, state, e
	}
	e := tx.QueryRow(ctx, `SELECT state,state_version,consumed_cursor,next_sequence,COALESCE(active_generation,0),status,reason,cell_id,routing_generation FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3 FOR UPDATE`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&g.State, &g.StateVersion, &g.Cursor, &g.NextSequence, &g.ActiveGeneration, &g.Status, &g.Reason, &g.CellID, &g.RoutingGeneration)
	if e != nil {
		return g, state, dbError(e)
	}
	e = tx.QueryRow(ctx, `SELECT state,intent FROM agent_activations WHERE org=$1 AND run=$2 AND agent=$3 AND generation=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, a.Generation).Scan(&state, &raw)
	if e != nil {
		return g, state, dbError(e)
	}
	expected, _ := json.Marshal(a)
	if !bytes.Equal(raw, expected) {
		return g, state, core.ErrConflict
	}
	if state.terminal() {
		return g, state, nil
	}
	var cell string
	var route uint64
	e = tx.QueryRow(ctx, `SELECT cell_id,routing_generation FROM experiments WHERE org=$1 AND id=$2`, a.Scope.OrganizationID, a.Scope.ExperimentID).Scan(&cell, &route)
	if e != nil {
		return g, state, e
	}
	if g.ActiveGeneration != a.Generation || g.CellID != a.CellID || g.RoutingGeneration != a.RoutingGeneration || cell != a.CellID || route != a.RoutingGeneration {
		return g, state, core.ErrConflict
	}
	return g, state, nil
}
func closeActivation(ctx context.Context, tx pgx.Tx, a execution.Activation, status activationState, reason string) error {
	_, e := tx.Exec(ctx, `UPDATE agent_activations SET state=$5,reason=$6 WHERE org=$1 AND run=$2 AND agent=$3 AND generation=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, a.Generation, status, reason)
	if e != nil {
		return e
	}
	if status == activationClosed {
		_, e = tx.Exec(ctx, `UPDATE agent_states SET active_generation=NULL,status=CASE WHEN status='active' THEN 'idle' ELSE status END WHERE org=$1 AND run=$2 AND agent=$3 AND active_generation=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, a.Generation)
	} else {
		_, e = tx.Exec(ctx, `UPDATE agent_states SET status=CASE WHEN status='finished' THEN status ELSE 'blocked' END,reason=CASE WHEN status='finished' THEN reason ELSE $5 END WHERE org=$1 AND run=$2 AND agent=$3 AND active_generation=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, a.Generation, reason)
		if e == nil {
			e = pullCreatingCleanup(ctx, tx, a.Scope, a.AgentID)
		}
	}
	return e
}

// NextInput incorporates FinishIfIdle: the final inbox check and generation
// closure share the very same row lock used by AppendEvent.
func (s *Store) NextInput(ctx context.Context, a execution.Activation) (execution.Next, error) {
	var n execution.Next
	e := s.shared(ctx, a.Scope, func(tx pgx.Tx, x core.Experiment) error {
		g, state, e := activationRow(ctx, tx, a)
		if e != nil {
			return e
		}
		if state.terminal() {
			n.Closed = true
			return nil
		}
		if e = s.freshAuthority(ctx, tx, a.Scope, false); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, `UPDATE agent_states SET observed_revision=$4 WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, x.Revision); e != nil {
			return e
		}
		l, deadline, now, e := limits(ctx, tx, a.Scope)
		if e != nil {
			return e
		}
		grant, grantDeadline, admitted, e := stepGrant(ctx, tx, a.Scope, a.AgentID, program.DecisionID(a.ID(), g.Cursor))
		if e != nil {
			return e
		}
		if admitted {
			l = grant
			deadline = grantDeadline
		} else {
			var original time.Time
			e := tx.QueryRow(ctx, `SELECT deadline FROM inbox_acceptance WHERE org=$1 AND run=$2 AND agent=$3 AND sequence=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, g.Cursor).Scan(&original)
			if e != nil && !errors.Is(e, pgx.ErrNoRows) {
				return e
			}
			if e == nil && original.Before(deadline) {
				deadline = original
			}
		}

		reason := ""
		if x.Fenced {
			reason = "cancelled"
		} else if !now.Before(deadline) && (!x.Paused || admitted) {
			reason = "duration_exhausted"
		}
		if reason != "" {
			n.Closed = true
			return closeActivation(ctx, tx, a, "blocked", reason)
		}
		var pending bool
		if e = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND state='pending')`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&pending); e != nil {
			return e
		}
		if pending {
			n.Pending = true
			return nil
		}
		if agentState(g.Status) == agentFinished || g.Cursor == g.NextSequence {
			n.Closed = true
			return closeActivation(ctx, tx, a, "closed", g.Status)
		}
		policy, e := agentPolicy(ctx, tx, a.Scope, a.AgentID)
		if e != nil {
			return e
		}
		if policy.Disabled {
			n.Closed = true
			return closeActivation(ctx, tx, a, "blocked", "agent_disabled")
		}
		if x.Paused && !admitted {
			n.Closed = true
			return holdActivation(ctx, tx, a)
		}
		if agentState(g.Status) == agentHeld {
			if _, e = tx.Exec(ctx, `UPDATE agent_states SET status='active',reason='' WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID); e != nil {
				return e
			}
		}

		if !admitted && g.Cursor >= uint64(l.Steps) {
			n.Closed = true
			return closeActivation(ctx, tx, a, "blocked", "steps_exhausted")
		}
		var raw, pb []byte
		var digest, version string
		e = tx.QueryRow(ctx, `SELECT request FROM agent_inbox WHERE org=$1 AND run=$2 AND agent=$3 AND sequence=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, g.Cursor).Scan(&raw)
		if e != nil {
			return e
		}
		sub, e := decodeSubmission(raw)
		if e != nil {
			return e
		}
		e = tx.QueryRow(ctx, `SELECT program,program_digest,program_version FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&pb, &digest, &version)
		if e != nil {
			return e
		}
		var p program.Script
		if e = json.Unmarshal(pb, &p); e != nil {
			return e
		}
		n.Input = program.Input{Version: 1, Scope: a.Scope, AgentID: a.AgentID, ActivationID: a.ID(), ActivationGeneration: a.Generation, DecisionID: program.DecisionID(a.ID(), g.Cursor), ProgramDigest: digest, ProgramVersion: version, Program: &p, State: g.State, StateVersion: g.StateVersion, Cursor: g.Cursor, Event: program.Event{ID: sub.EventID, Kind: sub.Kind, Data: sub.Data}, PolicyRevision: x.Revision, CellID: a.CellID, RoutingGeneration: a.RoutingGeneration}
		if version == "oci-step/v2" {
			n.Input.Version = 2
			n.Input.PublicationReceipt, e = trustedPublication(ctx, tx, n.Input)
			if e != nil {
				return e
			}
			n.Input.MessageSender, e = trustedSender(ctx, tx, n.Input)
			if e != nil {
				return e
			}
			n.Input.InputManifest, e = selectedInputManifest(ctx, tx, n.Input)
			if e != nil {
				return e
			}
		}
		if admitted {
			if e = s.grantAuthority(ctx, tx, a.Scope, a.AgentID, n.Input.DecisionID); e != nil {
				return e
			}
		}
		if !admitted {
			if e = saveGrant(ctx, tx, a.Scope, a.AgentID, n.Input.DecisionID, l, deadline); e != nil {
				return e
			}
		}
		return nil
	})
	return n, e
}
func (s *Store) ClaimActivation(ctx context.Context, cell string, route uint64, owner string, lease time.Duration) (execution.Claim, error) {
	var result execution.Claim
	s.claimMu.Lock()
	defer s.claimMu.Unlock()
	if cell == "" || route == 0 || owner == "" || lease < time.Second || lease > time.Minute {
		return result, core.ErrInvalid
	}
	type candidate struct {
		core.Scope
		Agent      string
		Generation uint64
	}
	candidates := []candidate{}
	// Read-only selection cannot publish ownership. Revalidate in a run-first tx.
	for _, comparison := range []string{">", "<="} {
		rows, e := s.pool.Query(ctx, `SELECT w.org,w.run,w.agent,w.activation FROM agent_wakeups w JOIN experiments e ON e.org=w.org AND e.id=w.run WHERE w.cell_id=$1 AND w.routing_generation=$2 AND w.ready_at<=clock_timestamp() AND (NOT e.paused OR e.fenced) AND w.org`+comparison+`$3 ORDER BY w.org,w.ready_at,w.run,w.agent LIMIT $4`, cell, route, s.activationTenant, 32-len(candidates))
		if e != nil {
			return result, e
		}
		candidates, e = pgx.AppendRows(candidates, rows, pgx.RowToStructByPos[candidate])
		if e != nil {
			return result, e
		}
		if len(candidates) == 32 {
			break
		}
	}
	for _, candidate := range candidates {
		s.activationTenant = candidate.Scope.OrganizationID
		var claim execution.Claim
		e := s.mutate(ctx, candidate.Scope, func(tx pgx.Tx, x core.Experiment) error {
			var raw []byte
			if e := tx.QueryRow(ctx, `SELECT intent FROM agent_activations WHERE org=$1 AND run=$2 AND agent=$3 AND generation=$4`, candidate.Scope.OrganizationID, candidate.Scope.ExperimentID, candidate.Agent, candidate.Generation).Scan(&raw); e != nil {
				return e
			}
			if e := json.Unmarshal(raw, &claim.Activation); e != nil {
				return e
			}
			a := claim.Activation
			if a.Scope != candidate.Scope || a.AgentID != candidate.Agent || a.Generation != candidate.Generation || a.CellID != cell || a.RoutingGeneration != route {
				return core.ErrConflict
			}
			g, state, e := activationRow(ctx, tx, a)
			if e != nil {
				return e
			}
			if x.Paused && !x.Fenced {
				return core.ErrNotFound
			}
			if !x.Fenced && !state.terminal() && g.Cursor < g.NextSequence {
				if e = s.freshAuthority(ctx, tx, a.Scope, false); e != nil {
					return e
				}
			}
			claim.Owner = owner
			e = tx.QueryRow(ctx, `UPDATE agent_wakeups SET owner=$5,claim_generation=claim_generation+1,ready_at=clock_timestamp()+$6*interval '1 second' WHERE org=$1 AND run=$2 AND agent=$3 AND activation=$4 AND cell_id=$7 AND routing_generation=$8 AND ready_at<=clock_timestamp() RETURNING claim_generation,ready_at`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, a.Generation, owner, lease.Seconds(), cell, route).Scan(&claim.Generation, &claim.Until)
			return dbError(e)
		})
		if e == nil {
			return claim, nil
		}
		if !errors.Is(e, core.ErrNotFound) && !errors.Is(e, core.ErrConflict) {
			return result, e
		}
	}
	return result, core.ErrNotFound
}
func (s *Store) AckActivation(ctx context.Context, c execution.Claim) error {
	a := c.Activation
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	tag, e := tx.Exec(ctx, `DELETE FROM agent_wakeups WHERE org=$1 AND run=$2 AND agent=$3 AND activation=$4 AND owner=$5 AND claim_generation=$6 AND ready_at=$7 AND ready_at>clock_timestamp()`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, a.Generation, c.Owner, c.Generation, c.Until)
	if e != nil {
		return e
	}
	if tag.RowsAffected() != 1 {
		return core.ErrConflict
	}
	_, e = tx.Exec(ctx, `UPDATE agent_activations SET state='active',check_at=clock_timestamp()+interval '30 seconds' WHERE org=$1 AND run=$2 AND agent=$3 AND generation=$4 AND state='pending'`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, a.Generation)
	if e != nil {
		return e
	}
	return tx.Commit(ctx)
}
func (s *Store) ActivationTerminal(ctx context.Context, a execution.Activation) (bool, error) {
	var state activationState
	var raw []byte
	e := s.pool.QueryRow(ctx, `SELECT state,intent FROM agent_activations WHERE org=$1 AND run=$2 AND agent=$3 AND generation=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, a.Generation).Scan(&state, &raw)
	if e != nil {
		return false, dbError(e)
	}
	want, _ := json.Marshal(a)
	if !bytes.Equal(want, raw) {
		return false, core.ErrConflict
	}
	return state.terminal(), nil
}
func (s *Store) CheckActivation(ctx context.Context, cell string, route uint64) (execution.Activation, error) {
	var a execution.Activation
	var raw []byte
	e := s.pool.QueryRow(ctx, `UPDATE agent_activations SET check_at=clock_timestamp()+interval '30 seconds' WHERE (org,run,agent,generation)=(SELECT org,run,agent,generation FROM agent_activations WHERE cell_id=$1 AND routing_generation=$2 AND state='active' AND check_at<clock_timestamp() ORDER BY check_at LIMIT 1 FOR UPDATE SKIP LOCKED) RETURNING intent`, cell, route).Scan(&raw)
	if e != nil {
		return a, dbError(e)
	}
	e = json.Unmarshal(raw, &a)
	return a, e
}
func (s *Store) BlockActivation(ctx context.Context, a execution.Activation, reason string) error {
	if reason != "workflow_terminal" && reason != "progression_failed" {
		return core.ErrInvalid
	}
	return s.shared(ctx, a.Scope, func(tx pgx.Tx, _ core.Experiment) error {
		_, state, e := activationRow(ctx, tx, a)
		if e != nil {
			return e
		}
		if state.terminal() {
			return nil
		}
		return closeActivation(ctx, tx, a, "blocked", reason)
	})
}
