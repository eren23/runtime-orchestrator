package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
)

type evidenceTable struct{ name, key, filter string }

// Child-first deletion order. Publication ownership is handled last and has
// only an experiment FK; physical cleanup needs no deleted action or payload.
var evidenceTables = []evidenceTable{
	{"execution_artifacts", "ARRAY[artifact]", ""},
	{"proposed_actions", "ARRAY[agent,action]", ""},
	{"agent_decisions", "ARRAY[agent,decision]", ""},
	{"agent_wakeups", "ARRAY[agent,activation::text]", ""},
	{"agent_activations", "ARRAY[agent,generation::text]", ""},
	{"agent_inbox", "ARRAY[agent,event]", ""},
	{"execution_retries", "ARRAY[agent,operation]", ""},
	{"agent_step_grants", "ARRAY[agent,decision]", ""},
	{"runtime_attempts", "ARRAY[agent,decision]", ""},
	{"gateway_attempts", "ARRAY[agent,action]", ""},
	{"agent_states", "ARRAY[agent]", ""},
	{"execution_registrations", "ARRAY[operation]", ""},
	{"outbox", "ARRAY[operation]", ""},
	{"commands", "ARRAY[operation]", " AND kind NOT IN ('close_for_retention','pin_evidence')"},
	{"effects", "ARRAY[operation]", ""},
	{"events", "ARRAY[sequence::text]", ""},
	{"artifact_publications", "ARRAY[agent,action]", ""},
	// Append only: historical manifests and cursors bind the earlier indices.
	{"model_operations", "ARRAY[operation]", ""},
	{"model_run_usage", "ARRAY[run]", ""},
	{"artifact_read_grants", "ARRAY[operation]", ""},
	{"input_artifacts", "ARRAY[artifact]", ""},
	{"input_ingests", "ARRAY[operation]", ""},
	{"local_artifact_owners", "ARRAY[agent,action]", ""},
	{"artifact_publication_receipts", "ARRAY[agent,action]", ""},
	{"artifact_event_origins", "ARRAY[agent,event]", ""},
	{"artifact_publication_deliveries", "ARRAY[agent,action]", ""},
	{"command_scheduling", "ARRAY[operation]", ""},
}

func evidenceQuery(t evidenceTable) string {
	return `SELECT ` + t.key + `,row_to_json(t)::text FROM ` + t.name + ` t WHERE org=$1 AND run=$2` + t.filter
}

type evidenceRow struct {
	Key []string
	Raw string
}

func evidenceBatch(ctx context.Context, tx pgx.Tx, k core.Scope, index int, cursor []string) ([]evidenceRow, error) {
	t := evidenceTables[index]
	rows, e := tx.Query(ctx, evidenceQuery(t)+` AND `+t.key+`>$3::text[] ORDER BY `+t.key+` LIMIT 32`, k.OrganizationID, k.ExperimentID, cursor)
	if e != nil {
		return nil, e
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[evidenceRow])
}
func (s *Store) manifestBatch(ctx context.Context, tx pgx.Tx, k core.Scope, index int, cursor []string) error {
	if index == len(evidenceTables) {
		// The experiment's fixed configuration is retained separately; charge its
		// maximum bounded encoding rather than a mutable revision/status snapshot.
		now := s.retentionNow()
		if _, e := tx.Exec(ctx, `UPDATE experiments SET retention_phase='closed' WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID); e != nil {
			return e
		}
		if _, e := tx.Exec(ctx, `UPDATE run_retention SET closed_at=$3,expires_at=$3::timestamptz+interval '30 days',expiry_pending=true,replay_reason='checking',verify_table=0,verify_cursor='{}',next_at=$3,charge=charge+131072 WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID, now); e != nil {
			return e
		}
		_, e := tx.Exec(ctx, `UPDATE commands SET state='completed',policy_effect='retention/closed' WHERE org=$1 AND run=$2 AND kind='close_for_retention'`, k.OrganizationID, k.ExperimentID)
		return e
	}
	rows, e := evidenceBatch(ctx, tx, k, index, cursor)
	if e != nil {
		return e
	}
	var charge int64
	var inserts pgx.Batch
	for _, r := range rows {
		inserts.Queue(`INSERT INTO retention_manifest(org,run,table_index,row_key,digest) VALUES($1,$2,$3,$4,$5)`, k.OrganizationID, k.ExperimentID, index, r.Key, program.Digest([]byte(r.Raw)))
		charge += int64(len(r.Raw)) + 1024
		if evidenceTables[index].name == "execution_artifacts" || evidenceTables[index].name == "input_artifacts" {
			var a struct {
				Size int64 `json:"size"`
			}
			if e = json.Unmarshal([]byte(r.Raw), &a); e != nil {
				return e
			}
			charge += a.Size
		}
		cursor = r.Key
	}
	if e = tx.SendBatch(ctx, &inserts).Close(); e != nil {
		return e
	}
	if len(rows) < 32 {
		index++
		cursor = []string{}
	}
	_, e = tx.Exec(ctx, `UPDATE run_retention SET table_index=$3,cursor=$4,charge=charge+$5 WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID, index, cursor, charge)
	return e
}
func retentionIndexes() string {
	out := ""
	for i, t := range evidenceTables {
		out += fmt.Sprintf("CREATE INDEX IF NOT EXISTS retention_rows_%d ON %s(org,run,(%s));\n", i, t.name, t.key)
	}
	return out
}

// Older callers also supply a table and a key. This check only guards the retention phase.
func (s *Store) checkRetainedContent(ctx context.Context, k core.Scope, _ int, _ []string) error {
	return retentionGuard(ctx, s.pool, k, true)
}
