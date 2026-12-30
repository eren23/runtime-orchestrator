package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
	"math"
	"time"
)

func currentPolicy(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...interface{}) pgx.Row
}, k core.Scope) (core.Policy, error) {
	p := core.Policy{SchemaVersion: 1, Limits: core.DefaultLimits(), Ceiling: core.DefaultLimits()}
	var l, c, unit []byte
	e := q.QueryRow(ctx, `SELECT revision,paused,fenced,execution_limits,execution_ceiling,calibration_unit,calibration_deadline FROM experiments WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID).Scan(&p.Revision, &p.Paused, &p.Fenced, &l, &c, &unit, &p.CalibrationDeadline)
	if e != nil {
		return p, dbError(e)
	}
	if unit != nil {
		p.CalibrationUnitSHA256 = program.Digest(unit)
	}
	if l != nil {
		if e = json.Unmarshal(l, &p.Limits); e != nil {
			return p, e
		}
	}
	if c != nil {
		e = json.Unmarshal(c, &p.Ceiling)
	}
	return p, e
}
func (s *Store) Policy(ctx context.Context, k core.Scope) (core.Policy, error) {
	if !validScope(k) {
		return core.Policy{}, core.ErrInvalid
	}
	return currentPolicy(ctx, s.pool, k)
}
func agentPolicy(ctx context.Context, tx pgx.Tx, k core.Scope, id string) (core.AgentPolicy, error) {
	var p core.AgentPolicy
	var b []byte
	e := tx.QueryRow(ctx, `SELECT action_policy FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3`, k.OrganizationID, k.ExperimentID, id).Scan(&b)
	if e != nil {
		return p, dbError(e)
	}
	e = json.Unmarshal(b, &p)
	return p, e
}

// A longer list of commands after an input counts as a change of authority.
const policySuffixLimit = 32

// policyUnchangedFor reports whether no command after the revision `from` changed the authority of the agent.
// A policy patch for one other agent writes the action policy of that agent only (applyPolicy).
// A patch of the run limits changes no admitted step: the step grant fixes the bounds of the step, and each
// other limit is read again in the transaction of its effect.
// A pause and a resume change no admitted step. A pause stops new admissions, and each admission reads it again.
// Each other case counts as a change: a cancel, a revoke, a retention command, a patch for this agent, a payload
// that the strict decoder refuses, a command with no policy/v1 effect, a revision with no command row, and more
// than policySuffixLimit commands.
// The caller holds the lock of the run in tx, so the revision of x and the command rows are one state.
// Each other check of the current policy of the agent stays in the caller.
func policyUnchangedFor(ctx context.Context, tx pgx.Tx, x core.Experiment, agent string, from uint64) (bool, error) {
	if x.Revision == from {
		return true, nil
	}
	if agent == "" || from == 0 || x.Revision < from || x.Revision-from > policySuffixLimit {
		return false, nil
	}
	rows, e := tx.Query(ctx, `SELECT kind,policy_effect,expected,revision,payload FROM commands WHERE org=$1 AND run=$2 AND revision>$3 ORDER BY revision LIMIT $4`, x.Scope.OrganizationID, x.Scope.ExperimentID, from, policySuffixLimit+1)
	if e != nil {
		return false, e
	}
	defer rows.Close()
	at := from
	for rows.Next() {
		var kind, effect string
		var expected, revision uint64
		var payload []byte
		if e = rows.Scan(&kind, &effect, &expected, &revision, &payload); e != nil {
			return false, e
		}
		if kind != string(core.CommandUpdate) || effect != "policy/v1" || expected != at || revision != at+1 {
			return false, nil
		}
		patch, e := core.DecodePolicyPatch(payload)
		if e != nil || (patch.Agent != nil && (patch.Agent.ID == "" || patch.Agent.ID == agent)) {
			return false, nil
		}
		at = revision
	}
	if e = rows.Err(); e != nil {
		return false, e
	}
	return at == x.Revision, nil
}

func applyPolicy(ctx context.Context, tx pgx.Tx, k core.Scope, patch core.PolicyPatch) error {
	p, e := currentPolicy(ctx, tx, k)
	if e != nil {
		return e
	}
	l, e := patch.ApplyLimits(p.Limits, p.Ceiling)
	if e != nil {
		return e
	}
	if patch.Paused != nil {
		p.Paused = *patch.Paused
	}
	if a := patch.Agent; a != nil {
		policy, e := agentPolicy(ctx, tx, k, a.ID)
		if e != nil {
			return e
		}
		if a.Role != nil {
			policy.Role = *a.Role
		}
		if a.Disabled != nil {
			policy.Disabled = *a.Disabled
		}
		if a.Recipients != nil {
			// A recipient can be an agent that the run gets later. The list gives no more than the default policy, which
			// permits each ID. A message to an agent that the run does not have fails at its dispatch as recipient_missing.
			policy.Recipients = *a.Recipients
		}
		if a.GatewayTargets != nil {
			policy.GatewayTargets = *a.GatewayTargets
		}
		if a.GatewayUses != nil {
			policy.GatewayUses = *a.GatewayUses
		}
		b, _ := json.Marshal(policy)
		if _, e = tx.Exec(ctx, `UPDATE agent_states SET action_policy=$4 WHERE org=$1 AND run=$2 AND agent=$3`, k.OrganizationID, k.ExperimentID, a.ID, b); e != nil {
			return e
		}
	}
	b, _ := json.Marshal(l)
	_, e = tx.Exec(ctx, `UPDATE experiments SET paused=$3,execution_limits=$4 WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID, p.Paused, b)
	return e
}

// Grants are immutable admission evidence. Policy changes never replace their
// byte allowance or deadline. Current role/fence checks remain independent.
func stepGrant(ctx context.Context, tx pgx.Tx, k core.Scope, agent, decision string) (core.Limits, time.Time, bool, error) {
	var l core.Limits
	var deadline time.Time
	var raw []byte
	e := tx.QueryRow(ctx, `SELECT limits,deadline FROM agent_step_grants WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, k.OrganizationID, k.ExperimentID, agent, decision).Scan(&raw, &deadline)
	if errors.Is(e, pgx.ErrNoRows) {
		return l, deadline, false, nil
	}
	if e != nil {
		return l, deadline, false, e
	}
	e = json.Unmarshal(raw, &l)
	return l, deadline, true, e
}
func saveGrant(ctx context.Context, tx pgx.Tx, k core.Scope, agent, decision string, l core.Limits, deadline time.Time) error {
	if e := bindRecoveryAdmission(ctx, tx, k, "grant", agent, decision); e != nil {
		return e
	}
	raw, _ := json.Marshal(l)
	_, e := tx.Exec(ctx, `INSERT INTO agent_step_grants(org,run,agent,decision,limits,deadline) VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT DO NOTHING`, k.OrganizationID, k.ExperimentID, agent, decision, raw, deadline)
	return e
}

// Closing the old generation and installing one successor happen under the
// same authority/agent locks as append. Retried old closures see its tombstone.
func holdActivation(ctx context.Context, tx pgx.Tx, a execution.Activation) error {
	if e := closeActivation(ctx, tx, a, "closed", "paused"); e != nil {
		return e
	}
	var counter uint64
	if e := tx.QueryRow(ctx, `SELECT activation_counter FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&counter); e != nil {
		return e
	}
	if counter >= math.MaxInt64 {
		return core.ErrExhausted
	}
	next := a
	next.Generation = counter + 1
	next.SchedulingVersion = 1
	next.Seal()
	raw, _ := json.Marshal(next)
	if _, e := tx.Exec(ctx, `INSERT INTO agent_activations(org,run,agent,generation,intent,state,reason,cell_id,routing_generation) VALUES($1,$2,$3,$4,$5,'pending','paused',$6,$7)`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, next.Generation, raw, a.CellID, a.RoutingGeneration); e != nil {
		return e
	}
	if _, e := tx.Exec(ctx, `INSERT INTO agent_wakeups(org,run,agent,activation,cell_id,routing_generation) VALUES($1,$2,$3,$4,$5,$6)`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, next.Generation, a.CellID, a.RoutingGeneration); e != nil {
		return e
	}
	_, e := tx.Exec(ctx, `UPDATE agent_states SET active_generation=$4,activation_generation=$4,activation_counter=$4,status=CASE WHEN status='finished' THEN status ELSE 'held' END,reason=CASE WHEN status='finished' THEN reason ELSE 'paused' END WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, next.Generation)
	return e
}
