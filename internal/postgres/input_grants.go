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
)

func (s *Store) GrantArtifactRead(ctx context.Context, k core.Scope, actor string, q execution.ReadGrant) (execution.GrantAcceptance, error) {
	var out execution.GrantAcceptance
	if !validID(actor) || q.Validate() != nil {
		return out, core.ErrInvalid
	}
	raw, _ := json.Marshal(q)
	ref, _ := json.Marshal(q.Ref)
	e := s.mutateLifecycle(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		if e := retentionGuard(ctx, tx, k, true); e != nil {
			return e
		}
		var old, b []byte
		var priorActor string
		e := tx.QueryRow(ctx, `SELECT request,receipt,actor FROM artifact_read_grants WHERE org=$1 AND run=$2 AND (operation=$3 OR idempotency=$4)`, k.OrganizationID, k.ExperimentID, q.OperationID, q.IdempotencyKey).Scan(&old, &b, &priorActor)
		if e == nil {
			if !bytes.Equal(raw, old) || priorActor != actor {
				return core.ErrConflict
			}
			if e = retentionGuard(ctx, tx, k, true); e != nil {
				return e
			}
			return json.Unmarshal(b, &out)
		}
		if !errors.Is(e, pgx.ErrNoRows) {
			return e
		}
		if e = retentionGuard(ctx, tx, k, false); e != nil {
			return e
		}
		if x.Fenced {
			return core.ErrDenied
		}
		if x.Revision != q.ExpectedRevision {
			return core.ErrConflict
		}
		var exists bool
		if e = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3)`, k.OrganizationID, k.ExperimentID, q.AgentID).Scan(&exists); e != nil {
			return e
		}
		if !exists {
			return core.ErrDenied
		}
		if _, e = artifactRefRow(ctx, tx, k, q.Ref); e != nil {
			return core.ErrDenied
		}
		var count int
		if e = tx.QueryRow(ctx, `SELECT count(*) FROM artifact_read_grants WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID).Scan(&count); e != nil {
			return e
		}
		if count >= 4096 {
			return core.ErrExhausted
		}
		out = execution.GrantAcceptance{Version: 1, OperationID: q.OperationID, State: "accepted"}
		if e = tx.QueryRow(ctx, `SELECT nextval(pg_get_serial_sequence('artifact_read_grants','sequence'))`).Scan(&out.Sequence); e != nil {
			return e
		}
		b, _ = json.Marshal(out)
		_, e = tx.Exec(ctx, `INSERT INTO artifact_read_grants(org,run,operation,idempotency,sequence,agent,artifact,ref,allow,actor,request,receipt) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`, k.OrganizationID, k.ExperimentID, q.OperationID, q.IdempotencyKey, out.Sequence, q.AgentID, q.Ref.ID, ref, q.Allow, actor, raw, b)
		return e
	})
	return out, e
}

// artifactRefRow verifies every field and returns genuine output provenance.
func artifactRefRow(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, k core.Scope, ref execution.ArtifactRef) (string, error) {
	table, producer := "execution_artifacts", "agent"
	if strings.HasPrefix(ref.ID, execution.InputPrefix) {
		table, producer = "input_artifacts", "''"
	}
	var digest, media, agent string
	var size int64
	e := q.QueryRow(ctx, `SELECT digest,size,media_type,`+producer+` FROM `+table+` WHERE org=$1 AND run=$2 AND artifact=$3`, k.OrganizationID, k.ExperimentID, ref.ID).Scan(&digest, &size, &media, &agent)
	if e != nil || ref.Validate() != nil || ref.SHA256 != digest || ref.Size != size || ref.MediaType != media {
		return "", core.ErrDenied
	}
	return agent, nil
}

// inputReadAuthority is called under the experiment lock. The worker supplies
// the persisted input; child code has no route accepting an agent identity.
func inputReadAuthority(ctx context.Context, tx pgx.Tx, x core.Experiment, in program.Input, ref execution.ArtifactRef) error {
	if e := runtimeAuthority(ctx, tx, x, in); e != nil {
		return core.ErrDenied
	}
	a, e := storedInputActivation(ctx, tx, in)
	if e != nil {
		return core.ErrDenied
	}
	if _, state, e := activationRow(ctx, tx, a); e != nil || state.terminal() {
		return core.ErrDenied
	}
	producer, e := artifactRefRow(ctx, tx, in.Scope, ref)
	if e != nil {
		return core.ErrDenied
	}
	var raw []byte
	var allow bool
	e = tx.QueryRow(ctx, `SELECT ref,allow FROM artifact_read_grants WHERE org=$1 AND run=$2 AND agent=$3 AND artifact=$4 ORDER BY sequence DESC LIMIT 1`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, ref.ID).Scan(&raw, &allow)
	// Output/checkpoint self-read is an explicit trusted provenance rule. An
	// explicit latest revoke overrides it; peers need their own exact grant.
	if errors.Is(e, pgx.ErrNoRows) {
		if producer == in.AgentID {
			return nil
		}
		return core.ErrDenied
	}
	expected, _ := json.Marshal(ref)
	if e != nil || !allow || !bytes.Equal(raw, expected) {
		return core.ErrDenied
	}
	return nil
}

func (s *Store) ResolveArtifactForInput(ctx context.Context, in program.Input, ref execution.ArtifactRef) (execution.Artifact, error) {
	check := func() error {
		return s.shared(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error { return inputReadAuthority(ctx, tx, x, in, ref) })
	}
	if e := check(); e != nil {
		return execution.Artifact{}, core.ErrDenied
	}
	a, e := s.Artifact(ctx, in.Scope, ref.ID)
	if e != nil {
		return execution.Artifact{}, core.ErrDenied
	}
	if a.Digest != ref.SHA256 || a.Size != ref.Size || a.MediaType != ref.MediaType {
		return execution.Artifact{}, core.ErrDenied
	}
	if e = check(); e != nil {
		return execution.Artifact{}, core.ErrDenied
	}
	return a, nil
}
