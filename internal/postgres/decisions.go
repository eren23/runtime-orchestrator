package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
)

// RegisterProgram is an internal immutable development admission primitive.
// It does not create an activation/inbox/wakeup; that public boundary is separate.
func (s *Store) RegisterProgram(ctx context.Context, in program.Input) error {
	if e := in.Validate(); e != nil {
		return e
	}
	if len(in.ProgramDigest) != 64 || !validID(in.ProgramVersion) || in.StateVersion != 0 || in.Cursor != 0 {
		return core.ErrInvalid
	}
	return s.mutate(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error {
		if e := s.freshAuthority(ctx, tx, in.Scope, false); e != nil {
			return e
		}
		if x.Fenced || x.Paused {
			return core.ErrDenied
		}
		if x.Revision != in.PolicyRevision {
			return core.ErrConflict
		}
		var cell string
		var gen uint64
		if e := tx.QueryRow(ctx, "SELECT cell_id,routing_generation FROM experiments WHERE org=$1 AND id=$2", in.Scope.OrganizationID, in.Scope.ExperimentID).Scan(&cell, &gen); e != nil {
			return e
		}
		if cell != in.CellID || gen != in.RoutingGeneration {
			return core.ErrConflict
		}
		if e := bindRecoveryAdmission(ctx, tx, in.Scope, "program", in.AgentID, in.AgentID); e != nil {
			return e
		}
		_, e := tx.Exec(ctx, `INSERT INTO agent_states(org,run,agent,program_digest,program_version,state,cell_id,routing_generation,activation_generation) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.ProgramDigest, in.ProgramVersion, []byte(in.State), in.CellID, in.RoutingGeneration, in.ActivationGeneration)
		return dbError(e)
	})
}
func readDecision(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...interface{}) pgx.Row
}, in program.Input) (program.Output, bool, error) {
	var out program.Output
	var old, b []byte
	e := q.QueryRow(ctx, `SELECT input,output FROM agent_decisions WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID).Scan(&old, &b)
	if errors.Is(e, pgx.ErrNoRows) {
		return out, false, nil
	}
	if e != nil {
		return out, false, e
	}
	_, exactInput, e := decodeDecisionInput(old)
	if e != nil {
		return out, false, e
	}
	out, exactOutput, e := decodeDecisionOutput(b)
	if e != nil {
		return out, false, e
	}
	if !exactInput || !exactOutput {
		return program.Output{}, false, errors.Join(errLegacyDecision, core.ErrContentUnavailable)
	}
	input := decisionInputBytes(in)
	if !bytes.Equal(input, old) {
		return program.Output{}, false, core.ErrConflict
	}
	return out, true, nil
}
func (s *Store) ReadDecision(ctx context.Context, in program.Input) (out program.Output, found bool, err error) {
	if e := in.Validate(); e != nil {
		return out, false, e
	}
	if e := s.contentGuard(ctx, in.Scope); e != nil {
		return out, false, e
	}
	// A shared lock on the run row holds the phase between the guard and the read.
	// A retained missing result never authorizes a new evaluation.
	tx, e := s.pool.Begin(ctx)
	if e != nil {
		return out, false, e
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	var phase string
	if e = tx.QueryRow(ctx, `SELECT retention_phase FROM experiments WHERE org=$1 AND id=$2 FOR SHARE`, in.Scope.OrganizationID, in.Scope.ExperimentID).Scan(&phase); e != nil {
		return out, false, dbError(e)
	}
	if phase == "expiring" || phase == "retired" {
		return out, false, core.ErrExpired
	}

	out, found, e = readDecision(ctx, tx, in)
	if errors.Is(e, errLegacyDecision) {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return out, false, s.contentFailure(ctx, in.Scope, "legacy_bytes_unavailable")
	}
	if phase != "open" && (e != nil || !found) && !errors.Is(e, core.ErrConflict) {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		reason := "corrupt"
		if e == nil {
			reason = "missing"
		}
		return out, false, s.contentFailure(ctx, in.Scope, reason)
	}
	if e != nil {
		return out, false, e
	}
	return out, found, tx.Commit(ctx)
}

// RecordDecision atomically compares state/cursor/ownership/policy, records the
// decision and all recoverable action intents, then advances saved state.
func (s *Store) RecordDecision(ctx context.Context, in program.Input, out program.Output) (program.Output, error) {
	if e := in.Validate(); e != nil {
		return out, e
	}
	if in.Version == 2 {
		out = program.AssignIdentities(in.DecisionID, out)
	}
	if (in.Version == 2) != (out.Version == 2) {
		return out, core.ErrInvalid
	}
	if e := out.Validate(); e != nil {
		return out, e
	}
	if !revision(in.StateVersion) || !revision(in.Cursor) || in.StateVersion == uint64(1<<63-1) || in.Cursor == uint64(1<<63-1) {
		return out, core.ErrExhausted
	}
	for i, a := range out.Actions {
		if a.ID != program.ActionID(in.DecisionID, i) {
			return out, core.ErrInvalid
		}
	}
	ib, ob := decisionInputBytes(in), decisionOutputBytes(out)
	if len(ib) > journalInputLimit(in.Version) || len(ob) > journalOutputLimit(out.Version) {
		return out, core.ErrExhausted
	}
	result := out
	e := s.shared(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error {
		if old, ok, e := readDecision(ctx, tx, in); e != nil {
			return e
		} else if ok {
			result = old
			return nil
		}
		if x.Fenced {
			return core.ErrDenied
		}
		if same, e := policyUnchangedFor(ctx, tx, x, in.AgentID, in.PolicyRevision); e != nil {
			return e
		} else if !same {
			return core.ErrPolicyChanged
		}
		var cell, digest, version string
		var gen, activation, stateVersion, cursor uint64
		var state []byte
		e := tx.QueryRow(ctx, `SELECT program_digest,program_version,state,state_version,consumed_cursor,activation_generation,cell_id,routing_generation FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3 FOR UPDATE`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID).Scan(&digest, &version, &state, &stateVersion, &cursor, &activation, &cell, &gen)
		if e != nil {
			return dbError(e)
		}
		// The shared authority lock allows overlapping retries to both miss the
		// early read. Reconcile again after serializing on the agent row.
		if old, ok, e := readDecision(ctx, tx, in); e != nil {
			return e
		} else if ok {
			result = old
			return nil
		}
		if e = s.grantAuthority(ctx, tx, in.Scope, in.AgentID, in.DecisionID); e != nil {
			return e
		}
		if activation != in.ActivationGeneration || cell != in.CellID || gen != in.RoutingGeneration || digest != in.ProgramDigest || version != in.ProgramVersion || stateVersion != in.StateVersion || cursor != in.Cursor || !bytes.Equal(state, in.State) {
			return core.ErrConflict
		}
		var runCell string
		var runGen uint64
		if e = tx.QueryRow(ctx, "SELECT cell_id,routing_generation FROM experiments WHERE org=$1 AND id=$2", in.Scope.OrganizationID, in.Scope.ExperimentID).Scan(&runCell, &runGen); e != nil {
			return e
		}
		if runCell != cell || runGen != gen {
			return core.ErrConflict
		}
		if program.IsOCI(in.ProgramVersion) {
			if in.Program == nil {
				return core.ErrInvalid
			}
			var recordedInput, receipt []byte
			if e = tx.QueryRow(ctx, `SELECT input,result FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID).Scan(&recordedInput, &receipt); e != nil {
				return core.ErrDenied
			}
			if !runtimeInputMatches(in, recordedInput) || receipt == nil {
				return core.ErrConflict
			}
			var result runtimewire.Result
			if json.Unmarshal(receipt, &result) != nil {
				return core.ErrInvalid
			}
			cfg, e := s.runtimePool(in.Scope, in.Program.OCI)
			if e != nil {
				return e
			}
			expected, e := validateRuntimeResult(in, cfg.Pool, result)
			if e != nil {
				return e
			}
			if !bytes.Equal(runtimewire.OutputBytes(expected), runtimewire.OutputBytes(out)) {
				return core.ErrConflict
			}
		}
		if in.Version == 2 && out.NextInputManifest != nil {
			manifest, err := execution.DecodeInputManifest(out.NextInputManifest)
			if err != nil {
				return err
			}
			if err = inputManifestAuthority(ctx, tx, x, in, manifest); err != nil {
				return err
			}
		}
		if in.Program != nil {
			var active uint64
			var status string
			var pb []byte
			if e = tx.QueryRow(ctx, `SELECT COALESCE(active_generation,0),program,status FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID).Scan(&active, &pb, &status); e != nil {
				return e
			}
			expected, _ := json.Marshal(in.Program)
			if status != "active" || active != in.ActivationGeneration || !bytes.Equal(pb, expected) || in.Program.Digest() != digest {
				return core.ErrConflict
			}
			var raw []byte
			if e = tx.QueryRow(ctx, `SELECT request FROM agent_inbox WHERE org=$1 AND run=$2 AND agent=$3 AND sequence=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.Cursor).Scan(&raw); e != nil {
				return e
			}
			sub, e := decodeSubmission(raw)
			if e != nil {
				return e
			}
			if sub.EventID != in.Event.ID || sub.Kind != in.Event.Kind || !bytes.Equal(sub.Data, in.Event.Data) {
				return core.ErrConflict
			}
			l, deadline, now, e := limits(ctx, tx, in.Scope)
			if e != nil {
				return e
			}
			grant, grantDeadline, admitted, e := stepGrant(ctx, tx, in.Scope, in.AgentID, in.DecisionID)
			if e != nil {
				return e
			}
			if !admitted {
				return core.ErrDenied
			}
			l = grant
			deadline = grantDeadline
			charge := len(ob)
			if in.Version == 2 {
				charge = out.ActionBodyBytes()
			}
			if !now.Before(deadline) || int64(len(out.State)) > l.StateBytes || int64(len(out.Actions)) > l.Fanout || int64(charge) > l.ActionBytes {
				return core.ErrExhausted
			}
		}
		policy, e := agentPolicy(ctx, tx, in.Scope, in.AgentID)
		if e != nil {
			return e
		}
		if policy.Disabled {
			return core.ErrDenied
		}
		if _, e = tx.Exec(ctx, `INSERT INTO agent_decisions(org,run,agent,decision,input,output,cursor,policy_revision) VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID, ib, ob, in.Cursor, in.PolicyRevision); e != nil {
			return dbError(e)
		}
		if e = saveInspectionProjection(ctx, tx, in.Scope, in.AgentID, "decisions", in.DecisionID, ib, ob, decisionMetadata(in, out)); e != nil {
			return e
		}
		for i, a := range out.Actions {
			b := actionBytes(a)
			if a.Kind == "artifact" {
				if e = s.reserveStorage(ctx, tx, in.Scope, int64(len(a.Content)), true); e != nil {
					return e
				}
			}
			if _, e = tx.Exec(ctx, `INSERT INTO proposed_actions(org,run,agent,decision,action,action_index,payload) VALUES($1,$2,$3,$4,$5,$6,$7)`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.DecisionID, a.ID, i, b); e != nil {
				return e
			}
			if e = saveInspectionProjection(ctx, tx, in.Scope, in.AgentID, "actions", a.ID, b, nil, actionMetadata(a)); e != nil {
				return e
			}
			if a.Kind == "artifact" {
				// reserveStorage above already refused a database that the removed S3 store bound.
				if _, e = tx.Exec(ctx, `INSERT INTO local_artifact_owners(org,run,agent,action,size) VALUES($1,$2,$3,$4,$5)`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, a.ID, len(a.Content)); e != nil {
					return e
				}
			}
		}
		_, e = tx.Exec(ctx, `UPDATE agent_states SET state=$4,state_version=state_version+1,consumed_cursor=consumed_cursor+1 WHERE org=$1 AND run=$2 AND agent=$3`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, []byte(out.State))
		return e
	})
	return result, e
}
