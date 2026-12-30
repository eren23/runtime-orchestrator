package postgres

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
	"time"
)

// DispatchAction commits exactly one local action with its disposition. Stable
// action IDs deduplicate delivery; locks are ordered before recipient mutation.
func (s *Store) DispatchAction(ctx context.Context, a execution.Activation) (bool, error) {
	if e := retentionGuard(ctx, s.pool, a.Scope, false); e != nil {
		return false, e
	}
	// Gateway intents use the same durable action queue, but outbound I/O is outside transactions.
	var peek []byte
	var p program.Action
	err := s.pool.QueryRow(ctx, `SELECT payload FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND state='pending' ORDER BY decision,action_index LIMIT 1`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&peek)
	if err == nil {
		var e error
		if p, e = decodeAction(peek); e != nil {
			return false, e
		}
		if p.Kind == "artifact" {
			if e := s.RequireDevelopmentArtifacts(ctx); e != nil {
				return false, e
			}
		}
		if p.Kind == "gateway" {
			if done, e := s.dispatchGateway(ctx, a, p); !errors.Is(e, core.ErrDenied) {
				return done, e
			}
			// The transaction below finds why. It ends the actions of a cancelled run and holds the agent of a paused run.
		}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return false, err
	}
	done, again := false, false
	e := s.shared(ctx, a.Scope, func(tx pgx.Tx, x core.Experiment) error {
		var raw []byte
		var actionID, decisionID string
		e := tx.QueryRow(ctx, `SELECT action,payload,decision FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND state='pending' ORDER BY decision,action_index LIMIT 1`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&actionID, &raw, &decisionID)
		if errors.Is(e, pgx.ErrNoRows) {
			done = true
			return nil
		}
		if e != nil {
			return e
		}
		proposal, e := decodeAction(raw)
		if e != nil {
			return e
		}
		// Concurrent reciprocal deliveries acquire the same sorted row-lock order.
		rows, e := tx.Query(ctx, `SELECT agent FROM agent_states WHERE org=$1 AND run=$2 AND (agent=$3 OR agent=$4) ORDER BY agent COLLATE "C" FOR UPDATE`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, proposal.Recipient)
		if e != nil {
			return e
		}
		for rows.Next() {
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return e
		}
		_, state, e := activationRow(ctx, tx, a)
		if e != nil {
			return e
		}
		if state.terminal() {
			done = true
			return nil
		}
		var current string
		e = tx.QueryRow(ctx, `SELECT state FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4 FOR UPDATE`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, actionID).Scan(&current)
		if e != nil {
			return e
		}
		if current != "pending" {
			return nil
		}
		if _, e = tx.Exec(ctx, `UPDATE agent_states SET observed_revision=$4 WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, x.Revision); e != nil {
			return e
		}
		l, deadline, now, e := limits(ctx, tx, a.Scope)
		if e != nil {
			return e
		}
		_, grantDeadline, admitted, e := stepGrant(ctx, tx, a.Scope, a.AgentID, decisionID)
		if e != nil {
			return e
		}
		if admitted {
			deadline = grantDeadline
		} else {
			// Pre-policy recorded actions were admitted under the immutable
			// creation limits; migration must not shorten that allowance.
			p, e := currentPolicy(ctx, tx, a.Scope)
			if e != nil {
				return e
			}
			deadline = deadline.Add(time.Duration(p.Ceiling.DurationSeconds-l.DurationSeconds) * time.Second)
		}
		if x.Fenced || !now.Before(deadline) {
			reason := "cancelled"
			if !x.Fenced {
				reason = "duration_exhausted"
			}
			// A gateway call that can have been sent stays pending until its end is known.
			_, e = tx.Exec(ctx, `UPDATE proposed_actions p SET state='fenced',reason=$4 WHERE org=$1 AND run=$2 AND agent=$3 AND state='pending' AND NOT EXISTS(SELECT 1 FROM gateway_attempts g WHERE g.org=p.org AND g.run=p.run AND g.agent=p.agent AND g.action=p.action AND g.state='dispatched')`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, reason)
			if e != nil {
				return e
			}
			done = true
			return closeActivation(ctx, tx, a, "blocked", reason)
		}
		if proposal.Kind == "gateway" {
			if !x.Paused {
				again = p.ID == proposal.ID
				return nil
			}
			done = true
			return holdActivation(ctx, tx, a)
		}
		policy, e := agentPolicy(ctx, tx, a.Scope, a.AgentID)
		if e != nil {
			return e
		}
		if !policy.Allows(proposal.Kind, proposal.Recipient) {
			_, e = tx.Exec(ctx, `UPDATE proposed_actions SET state='fenced',reason='action_policy_denied' WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, actionID)
			return e
		}
		if e = s.grantAuthority(ctx, tx, a.Scope, a.AgentID, decisionID); e != nil {
			return e
		}
		status, reason := "delivered", ""
		switch proposal.Kind {
		case "message":
			sub := execution.Submission{Version: 1, EventID: actionID, ExpectedRevision: x.Revision, Kind: "message", Data: proposal.Message}
			_, e = s.appendInput(ctx, tx, a.Scope, proposal.Recipient, sub, x, true, a.AgentID)
			if failure := recipientFailure(e); failure != "" {
				status, reason = "failed", failure
			} else if e != nil {
				return e
			}
		case "artifact":
			if proposal.Artifact == nil || proposal.Artifact.ID != actionID || proposal.Artifact.Size != int64(len(proposal.Content)) || proposal.Artifact.Digest != program.Digest(proposal.Content) || len(proposal.Content) > 65536 {
				status, reason = "failed", "invalid_artifact"
				break
			}
			if _, e := lockArtifactStorage(ctx, tx); e != nil {
				return e
			}
			// Legacy proposals lack owners; adopt them before their first publication.
			var owned bool
			if e := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM local_artifact_owners WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4)`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, actionID).Scan(&owned); e != nil {
				return e
			}
			if !owned {
				if _, e := tx.Exec(ctx, `INSERT INTO local_artifact_owners(org,run,agent,action,size) VALUES($1,$2,$3,$4,$5)`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, actionID, len(proposal.Content)); e != nil {
					return e
				}
			}
			tag, e := tx.Exec(ctx, `UPDATE agent_states SET artifact_bytes=artifact_bytes+$4 WHERE org=$1 AND run=$2 AND agent=$3 AND artifact_bytes<=$5::bigint-$4::bigint`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, len(proposal.Content), l.ArtifactBytes)
			if e != nil {
				return e
			}
			if tag.RowsAffected() != 1 {
				status, reason = "failed", "artifact_capacity_exhausted"
				break
			}
			_, e = tx.Exec(ctx, `INSERT INTO execution_artifacts(org,run,artifact,agent,action,digest,size,media_type,content) VALUES($1,$2,$3,$4,$3,$5,$6,$7,$8)`, a.Scope.OrganizationID, a.Scope.ExperimentID, actionID, a.AgentID, proposal.Artifact.Digest, proposal.Artifact.Size, proposal.MediaType, nonnil(proposal.Content))
			if e != nil {
				return e
			}
			if e = recordPublicationReceipt(ctx, tx, a.Scope, a.AgentID, actionID); e != nil {
				return e
			}
		case "finish":
			_, e = tx.Exec(ctx, `UPDATE agent_states SET status='finished',reason='explicit_finish' WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID)
			if e != nil {
				return e
			}
		default:
			status, reason = "failed", "unsupported_action"
		}
		_, e = tx.Exec(ctx, `UPDATE proposed_actions SET state=$5,reason=$6 WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, actionID, status, reason)
		return e
	})
	if e == nil && again {
		// Nothing refuses the call now. A resume can have come after the refusal, so the second answer decides.
		return s.dispatchGateway(ctx, a, p)
	}
	return done, e
}
