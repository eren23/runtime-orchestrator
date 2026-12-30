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
	"strings"
	"time"
)

func (s *Store) CreateExecution(ctx context.Context, k core.Scope, b core.Budget, l execution.Limits) (core.Experiment, error) {
	if e := l.Validate(); e != nil {
		return core.Experiment{}, e
	}
	return s.create(ctx, k, b, &l)
}
func (s *Store) shared(ctx context.Context, k core.Scope, f func(pgx.Tx, core.Experiment) error) error {
	if !validScope(k) {
		return core.ErrInvalid
	}
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	x, e := scanExperiment(tx.QueryRow(ctx, "SELECT "+fields+" FROM experiments WHERE org=$1 AND id=$2 FOR SHARE", k.OrganizationID, k.ExperimentID))
	if e != nil {
		return e
	}
	if e = retentionGuard(ctx, tx, k, false); e != nil {
		return e
	}
	if e = f(tx, x); e != nil {
		return e
	}
	return dbError(tx.Commit(ctx))
}
func limits(ctx context.Context, tx pgx.Tx, k core.Scope) (execution.Limits, time.Time, time.Time, error) {
	var b []byte
	var created, now time.Time
	var cap *time.Time
	e := tx.QueryRow(ctx, `SELECT execution_limits,execution_created_at,clock_timestamp(),calibration_deadline FROM experiments WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID).Scan(&b, &created, &now, &cap)
	l := execution.DefaultLimits()
	if e == nil && b != nil {
		e = json.Unmarshal(b, &l)
	}
	deadline := created.Add(time.Duration(l.DurationSeconds) * time.Second)
	if cap != nil && cap.Before(deadline) {
		deadline = *cap
	}
	return l, deadline, now, e
}
func (s *Store) RegisterAgent(ctx context.Context, k core.Scope, r execution.Registration) (execution.Receipt, error) {
	var receipt execution.Receipt
	if e := r.Validate(); e != nil {
		return receipt, e
	}
	if program.IsOCI(r.Program.Version) {
		if cfg, e := s.runtimePool(k, r.Program.OCI); e != nil {
			return receipt, e
		} else if cfg.Pool.ProgressVersion != r.ProgressVersion || (cfg.Pool.StepVersion == 2) != (r.Program.Version == "oci-step/v2") {
			return receipt, core.ErrDenied
		}
	}
	r.ProgramDigest = r.Program.Digest()
	raw := registrationBytes(r)
	e := s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		var old, b []byte
		e := tx.QueryRow(ctx, `SELECT request,receipt FROM execution_registrations WHERE org=$1 AND run=$2 AND (operation=$3 OR idempotency=$4)`, k.OrganizationID, k.ExperimentID, r.OperationID, r.IdempotencyKey).Scan(&old, &b)
		if e == nil {
			if !bytes.Equal(raw, old) {
				return core.ErrConflict
			}
			return json.Unmarshal(b, &receipt)
		}
		if !errors.Is(e, pgx.ErrNoRows) {
			return e
		}
		if e := s.freshAuthority(ctx, tx, k, false); e != nil {
			return e
		}
		if e := refuseLegacyCalibration(ctx, tx, k); e != nil {
			return e
		}
		if x.Fenced || x.Paused {
			return core.ErrDenied
		}
		if x.Revision != r.ExpectedRevision {
			return core.ErrConflict
		}
		l, deadline, now, e := limits(ctx, tx, k)
		if e != nil {
			return e
		}
		if !now.Before(deadline) {
			return core.ErrExhausted
		}
		pb, _ := json.Marshal(r.Program)
		chargedProgram := pb
		if r.Program.Version == "oci-step/v2" {
			config := r.Program
			config.InputManifest = nil
			chargedProgram, _ = json.Marshal(config)
		}
		if int64(len(chargedProgram)) > l.ProgramBytes || int64(len(r.InitialState)) > l.StateBytes || int64(len(r.Program.Actions)) > l.Fanout {
			return core.ErrExhausted
		}
		var cell string
		var route uint64
		e = tx.QueryRow(ctx, `UPDATE experiments SET registered_agents=registered_agents+1 WHERE org=$1 AND id=$2 AND registered_agents<$3 RETURNING cell_id,routing_generation`, k.OrganizationID, k.ExperimentID, l.Agents).Scan(&cell, &route)
		if errors.Is(e, pgx.ErrNoRows) {
			return core.ErrExhausted
		}
		if e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `INSERT INTO agent_states(org,run,agent,program_digest,program_version,state,cell_id,routing_generation,program) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, k.OrganizationID, k.ExperimentID, r.AgentID, r.ProgramDigest, r.Program.Version, []byte(r.InitialState), cell, route, pb)
		if e != nil {
			return dbError(e)
		}
		receipt = execution.Receipt{ProgramDigest: r.ProgramDigest, Namespace: "registrations", ID: r.OperationID, AgentID: r.AgentID, State: "accepted"}
		b, _ = json.Marshal(receipt)
		_, e = tx.Exec(ctx, `INSERT INTO execution_registrations(org,run,operation,idempotency,request,receipt) VALUES($1,$2,$3,$4,$5,$6)`, k.OrganizationID, k.ExperimentID, r.OperationID, r.IdempotencyKey, raw, b)
		return dbError(e)
	})
	return receipt, e
}
func (s *Store) AppendEvent(ctx context.Context, k core.Scope, agent string, r execution.Submission) (execution.Receipt, error) {
	var receipt execution.Receipt
	if !program.SafeID(agent) {
		return receipt, core.ErrInvalid
	}
	if e := r.Validate(); e != nil {
		return receipt, e
	}
	e := s.shared(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		var e error
		receipt, e = s.appendInput(ctx, tx, k, agent, r, x, false, "")
		return e
	})
	return receipt, e
}

// Caller holds the shared authority lock. Recipient row serializes sequence and
// the final idle check; no run-wide sequence is allocated for agent messages.
func (s *Store) appendInput(ctx context.Context, tx pgx.Tx, k core.Scope, agent string, r execution.Submission, x core.Experiment, internal bool, sender string) (execution.Receipt, error) {
	var receipt execution.Receipt
	var seq, cursor, counter, active, route uint64
	var cell, status, version string
	e := tx.QueryRow(ctx, `SELECT next_sequence,consumed_cursor,activation_counter,COALESCE(active_generation,0),cell_id,routing_generation,status,program_version FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3 FOR UPDATE`, k.OrganizationID, k.ExperimentID, agent).Scan(&seq, &cursor, &counter, &active, &cell, &route, &status, &version)
	if e != nil {
		return receipt, dbError(e)
	}
	if version == "oci-step/v2" && (len(r.Data) > program.MaxEventV2 || (!internal && strings.HasPrefix(r.EventID, execution.PublicationEventPrefix))) {
		return receipt, core.ErrInvalid
	}
	raw := submissionBytes(r)
	var old, b []byte
	e = tx.QueryRow(ctx, `SELECT request,receipt FROM agent_inbox WHERE org=$1 AND run=$2 AND agent=$3 AND event=$4`, k.OrganizationID, k.ExperimentID, agent, r.EventID).Scan(&old, &b)
	if e == nil {
		if !bytes.Equal(old, raw) {
			return receipt, core.ErrConflict
		}
		e = json.Unmarshal(b, &receipt)
		return receipt, e
	}
	if !errors.Is(e, pgx.ErrNoRows) {
		return receipt, e
	}
	if e := s.freshAuthority(ctx, tx, k, false); e != nil {
		return receipt, e
	}
	if x.Fenced || (x.Paused && !internal) {
		return receipt, core.ErrDenied
	}
	if x.Revision != r.ExpectedRevision {
		return receipt, core.ErrConflict
	}
	// A blocked agent can get a retry, so the result of a gateway call waits in its inbox. The agent stays blocked.
	if status == "finished" || status == "exhausted" || status == "blocked" && !(internal && r.Kind == "gateway_result") {
		return receipt, core.ErrDenied
	}
	l, deadline, now, e := limits(ctx, tx, k)
	if e != nil {
		return receipt, e
	}
	if !now.Before(deadline) || seq-cursor >= uint64(l.PendingEvents) || seq >= uint64(l.Steps) || int64(len(r.Data)) > l.EventBytes {
		return receipt, core.ErrExhausted
	}
	if active == 0 {
		active = counter + 1
		a := execution.Activation{Scope: k, AgentID: agent, Generation: active, CellID: cell, RoutingGeneration: route}
		version, e := registrationProgressVersion(ctx, tx, k, agent)
		if e != nil {
			return receipt, e
		}
		a.ProgressVersion = version
		a.SchedulingVersion = 1
		a.Seal()
		intent, _ := json.Marshal(a)
		if _, e = tx.Exec(ctx, `INSERT INTO agent_activations(org,run,agent,generation,intent,state,cell_id,routing_generation) VALUES($1,$2,$3,$4,$5,'pending',$6,$7)`, k.OrganizationID, k.ExperimentID, agent, active, intent, cell, route); e != nil {
			return receipt, e
		}
		if _, e = tx.Exec(ctx, `INSERT INTO agent_wakeups(org,run,agent,activation,cell_id,routing_generation) VALUES($1,$2,$3,$4,$5,$6)`, k.OrganizationID, k.ExperimentID, agent, active, cell, route); e != nil {
			return receipt, e
		}
	}
	receipt = execution.Receipt{Namespace: "events", ID: r.EventID, AgentID: agent, State: "accepted", Sequence: seq, Generation: active, Sender: sender}
	b, _ = json.Marshal(receipt)
	if _, e = tx.Exec(ctx, `INSERT INTO agent_inbox(org,run,agent,event,sequence,request,receipt) VALUES($1,$2,$3,$4,$5,$6,$7)`, k.OrganizationID, k.ExperimentID, agent, r.EventID, seq, raw, b); e != nil {
		return receipt, e
	}
	if _, e = tx.Exec(ctx, `INSERT INTO inbox_acceptance(org,run,agent,sequence,deadline) VALUES($1,$2,$3,$4,$5)`, k.OrganizationID, k.ExperimentID, agent, seq, deadline); e != nil {
		return receipt, e
	}
	_, e = tx.Exec(ctx, `UPDATE agent_states SET next_sequence=next_sequence+1,activation_counter=$4,activation_generation=$4,active_generation=$4,status=CASE WHEN status IN ('blocked','active') THEN status WHEN $5 THEN 'held' ELSE 'active' END,reason=CASE WHEN status IN ('blocked','active') THEN reason WHEN $5 THEN 'paused' ELSE '' END WHERE org=$1 AND run=$2 AND agent=$3`, k.OrganizationID, k.ExperimentID, agent, active, x.Paused)
	return receipt, e
}
