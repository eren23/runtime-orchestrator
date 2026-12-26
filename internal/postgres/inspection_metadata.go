package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
	"strconv"
)

func decisionMetadata(in program.Input, out program.Output) map[string]any {
	return map[string]any{"decision_id": in.DecisionID, "cursor": in.Cursor, "state_version": in.StateVersion + 1, "policy_revision": in.PolicyRevision, "action_count": len(out.Actions)}
}
func actionMetadata(a program.Action) map[string]any {
	var artifact any
	if a.Artifact != nil {
		artifact = map[string]any{"artifact_id": a.Artifact.ID, "sha256": a.Artifact.Digest, "size": a.Artifact.Size}
	}
	return map[string]any{"kind": a.Kind, "recipient": a.Recipient, "artifact": artifact}
}
func saveInspectionProjection(ctx context.Context, tx pgx.Tx, k core.Scope, agent, kind, id string, source, aux []byte, v map[string]any) error {
	b, e := json.Marshal(v)
	if e != nil {
		return e
	}
	_, e = tx.Exec(ctx, `INSERT INTO inspection_projection(org,run,agent,kind,identity,source_digest,auxiliary_digest,metadata,metadata_digest) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) ON CONFLICT DO NOTHING`, k.OrganizationID, k.ExperimentID, agent, kind, id, program.Digest(source), program.Digest(aux), b, program.Digest(b))
	return e
}

// The fields follow the columns of both journal queries in order.
type inspectionRow struct {
	ID                                      string
	Seq                                     uint64
	State, Reason, Decision                 string
	Size                                    int
	Metadata                                []byte
	MetadataDigest, SourceDigest, AuxDigest *string
	Source, Aux, Phase                      string
	Manifest                                *string
	Actual                                  string
}

func (r inspectionRow) projection() (map[string]any, bool) {
	if r.SourceDigest == nil || *r.SourceDigest != r.Source || r.AuxDigest == nil || *r.AuxDigest != r.Aux {
		return nil, false
	}
	var v map[string]any
	ok := r.MetadataDigest != nil && *r.MetadataDigest == program.Digest(r.Metadata) && json.Unmarshal(r.Metadata, &v) == nil && v != nil
	return v, ok
}

// JournalMetadata checks exact selected source bytes, not a cached summary.
// PostgreSQL hashes only indexed selected rows and transfers bounded metadata.
// A legacy row without a projection uses the existing exact decoder, within a
// 512KiB fallback budget. Default content pagination remains unchanged.
func (s *Store) JournalMetadata(ctx context.Context, k core.Scope, agent, kind string, after uint64, limit int) ([]map[string]any, string, error) {
	out := []map[string]any{}
	next := ""
	if limit < 1 || limit > 100 || after > 1<<63-1 || !program.SafeID(agent) || (kind != "decisions" && kind != "actions") {
		return nil, "", core.ErrInvalid
	}
	if _, e := s.Agent(ctx, k, agent); e != nil {
		return nil, "", e
	}
	query := decisionMetadataSQL
	if kind == "actions" {
		query = actionMetadataSQL
	}
	rows, e := s.pool.Query(ctx, query, k.OrganizationID, k.ExperimentID, agent, after, limit)
	if e != nil {
		return nil, "", e
	}
	records, e := pgx.CollectRows(rows, pgx.RowToStructByPos[inspectionRow])
	if e != nil {
		return nil, "", e
	}
	legacyBytes := 0
	for _, r := range records {
		if e = retentionAccess(r.Phase, true); e != nil {
			return nil, "", e
		}
		if r.Phase == "closed" && (r.Manifest == nil || *r.Manifest != r.Actual) {
			return nil, "", s.contentFailure(ctx, k, "corrupt")
		}
		var v map[string]any
		if r.Metadata != nil {
			var ok bool
			if v, ok = r.projection(); !ok {
				return nil, "", s.contentFailure(ctx, k, "corrupt")
			}
		} else {
			if legacyBytes+r.Size > 512*1024 {
				if len(out) == 0 {
					return nil, "", core.ErrContentUnavailable
				}
				break
			}
			legacyBytes += r.Size
			if kind == "decisions" {
				d, e := s.Decision(ctx, k, agent, r.ID)
				if e != nil {
					return nil, "", e
				}
				v = decisionMetadata(d.Input, d.Output)
			} else {
				a, e := s.Action(ctx, k, agent, r.ID)
				if e != nil {
					return nil, "", e
				}
				v = actionMetadata(a.Proposal)
			}
		}
		if kind == "actions" {
			v["action_id"] = r.ID
			v["sequence"] = r.Seq
			v["decision_id"] = r.Decision
			v["status"] = r.State
			v["reason"] = r.Reason
		}
		out = append(out, v)
		next = strconv.FormatUint(r.Seq+1, 10)
	}
	if e = s.contentGuard(ctx, k); e != nil {
		return nil, "", e
	}
	return out, next, nil
}

const decisionMetadataSQL = `SELECT d.decision,d.cursor,'','',d.decision,octet_length(d.input)+octet_length(d.output),p.metadata,p.metadata_digest,p.source_digest,p.auxiliary_digest,encode(sha256(d.input),'hex'),encode(sha256(d.output),'hex'),e.retention_phase,m.digest,CASE WHEN e.retention_phase='closed' THEN encode(sha256(convert_to(row_to_json(d)::text,'UTF8')),'hex') ELSE '' END FROM agent_decisions d JOIN experiments e ON e.org=d.org AND e.id=d.run LEFT JOIN inspection_projection p ON p.org=d.org AND p.run=d.run AND p.agent=d.agent AND p.kind='decisions' AND p.identity=d.decision LEFT JOIN retention_manifest m ON m.org=d.org AND m.run=d.run AND m.table_index=2 AND m.row_key=ARRAY[d.agent,d.decision] WHERE d.org=$1 AND d.run=$2 AND d.agent=$3 AND d.cursor>=$4 ORDER BY d.cursor LIMIT $5`
const actionMetadataSQL = `SELECT a.action,d.cursor*32+a.action_index,a.state,a.reason,a.decision,octet_length(a.payload),p.metadata,p.metadata_digest,p.source_digest,p.auxiliary_digest,encode(sha256(a.payload),'hex'),encode(sha256(''::bytea),'hex'),e.retention_phase,m.digest,CASE WHEN e.retention_phase='closed' THEN encode(sha256(convert_to(row_to_json(a)::text,'UTF8')),'hex') ELSE '' END FROM agent_decisions d JOIN proposed_actions a ON a.org=d.org AND a.run=d.run AND a.agent=d.agent AND a.decision=d.decision JOIN experiments e ON e.org=a.org AND e.id=a.run LEFT JOIN inspection_projection p ON p.org=a.org AND p.run=a.run AND p.agent=a.agent AND p.kind='actions' AND p.identity=a.action LEFT JOIN retention_manifest m ON m.org=a.org AND m.run=a.run AND m.table_index=1 AND m.row_key=ARRAY[a.agent,a.action] WHERE a.org=$1 AND a.run=$2 AND a.agent=$3 AND d.cursor>=$4/32 AND d.cursor*32+a.action_index>=$4 ORDER BY d.cursor,a.action_index LIMIT $5`
