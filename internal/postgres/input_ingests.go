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

func (s *Store) IngestInput(ctx context.Context, k core.Scope, uploader string, q execution.InputIngest) (execution.InputStatus, error) {
	var out execution.InputStatus
	if q.Validate() != nil || !validID(uploader) {
		return out, core.ErrInvalid
	}
	raw, _ := json.Marshal(q)
	identity, _ := json.Marshal([]string{"input/v1", k.OrganizationID, k.ExperimentID, q.OperationID})
	ref := execution.ArtifactRef{Version: 1, ID: execution.InputPrefix + program.Digest(identity), SHA256: q.SHA256, Size: q.Size, MediaType: q.MediaType}
	e := s.mutateLifecycle(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		if e := retentionGuard(ctx, tx, k, true); e != nil {
			return e
		}
		var old, b []byte
		var actor string
		e := tx.QueryRow(ctx, `SELECT request,receipt,uploader FROM input_ingests WHERE org=$1 AND run=$2 AND (operation=$3 OR idempotency=$4)`, k.OrganizationID, k.ExperimentID, q.OperationID, q.IdempotencyKey).Scan(&old, &b, &actor)
		if e == nil {
			if !bytes.Equal(old, raw) || actor != uploader {
				return core.ErrConflict
			}
			if e = retentionGuard(ctx, tx, k, true); e != nil {
				return e
			}
			return json.Unmarshal(b, &out.Receipt)
		}
		if !errors.Is(e, pgx.ErrNoRows) {
			return e
		}
		if e = retentionGuard(ctx, tx, k, false); e != nil {
			return e
		}
		if e = s.freshAuthority(ctx, tx, k, false); e != nil {
			return e
		}
		if x.Fenced || x.Paused {
			return core.ErrDenied
		}
		if x.Revision != q.ExpectedRevision {
			return core.ErrConflict
		}
		if e = bindRecoveryAdmission(ctx, tx, k, "input", "", q.OperationID); e != nil {
			return e
		}
		if e = s.reserveStorage(ctx, tx, k, q.Size, true); e != nil {
			return e
		}
		out.Receipt = execution.InputAcceptance{Version: 1, OperationID: q.OperationID, State: "accepted", Publication: "pending", Ref: ref}
		b, _ = json.Marshal(out.Receipt)
		_, e = tx.Exec(ctx, `INSERT INTO input_ingests(org,run,operation,idempotency,artifact,uploader,request,receipt,digest,size,media_type,object_key,state,held) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'','ready',false)`, k.OrganizationID, k.ExperimentID, q.OperationID, q.IdempotencyKey, ref.ID, uploader, raw, b, q.SHA256, q.Size, q.MediaType)
		if e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `INSERT INTO input_artifacts(org,run,artifact,operation,uploader,digest,size,media_type,content) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, k.OrganizationID, k.ExperimentID, ref.ID, q.OperationID, uploader, q.SHA256, q.Size, q.MediaType, nonnil(q.Content))
		return e
	})
	if e != nil {
		return execution.InputStatus{}, e
	}
	return s.InputIngestStatus(ctx, k, out.Receipt.OperationID)
}
func (s *Store) InputIngestStatus(ctx context.Context, k core.Scope, op string) (execution.InputStatus, error) {
	var out execution.InputStatus
	var raw []byte
	var state string
	if !validScope(k) || !program.SafeID(op) {
		return out, core.ErrInvalid
	}
	if e := s.contentGuard(ctx, k); e != nil {
		return out, e
	}
	e := s.pool.QueryRow(ctx, `SELECT receipt,state FROM input_ingests WHERE org=$1 AND run=$2 AND operation=$3`, k.OrganizationID, k.ExperimentID, op).Scan(&raw, &state)
	if e != nil {
		return out, dbError(e)
	}
	if e = s.checkRetainedContent(ctx, k, 21, []string{op}); e != nil {
		return out, e
	}
	if e = json.Unmarshal(raw, &out.Receipt); e != nil {
		return out, e
	}
	out.Ref = out.Receipt.Ref
	out.Publication = "pending"
	if state == "ready" {
		out.Publication = "ready"
	}
	if state == "quarantined" || state == "cleaned" {
		out.Publication = "quarantined"
	}
	return out, nil
}
func (s *Store) inputArtifact(ctx context.Context, k core.Scope, id string) (execution.Artifact, error) {
	var a execution.Artifact
	var key string
	if !strings.HasPrefix(id, execution.InputPrefix) {
		return a, core.ErrNotFound
	}
	e := s.pool.QueryRow(ctx, `SELECT artifact,digest,size,media_type,content,object_key FROM input_artifacts WHERE org=$1 AND run=$2 AND artifact=$3`, k.OrganizationID, k.ExperimentID, id).Scan(&a.ID, &a.Digest, &a.Size, &a.MediaType, &a.Content, &key)
	if e != nil {
		return a, dbError(e)
	}
	if e = s.checkRetainedContent(ctx, k, 20, []string{id}); e != nil {
		return execution.Artifact{}, e
	}
	// A legacy row of the removed S3 store has its bytes outside PostgreSQL.
	if key != "" {
		return execution.Artifact{}, s.contentFailure(ctx, k, "unavailable")
	}
	if a.Size != int64(len(a.Content)) || a.Digest != program.Digest(a.Content) {
		return execution.Artifact{}, s.contentFailure(ctx, k, "corrupt")
	}
	if e = s.contentGuard(ctx, k); e != nil {
		return execution.Artifact{}, e
	}
	return a, nil
}
