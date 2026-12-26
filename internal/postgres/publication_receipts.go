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
)

// Called in the same transaction as verified catalog visibility. Successful
// publication is independent of inbox delivery, which has its own finite queue.
func recordPublicationReceipt(ctx context.Context, tx pgx.Tx, k core.Scope, agent, action string) error {
	var version string
	if err := tx.QueryRow(ctx, `SELECT program_version FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3`, k.OrganizationID, k.ExperimentID, agent).Scan(&version); err != nil {
		return err
	}
	if version != "oci-step/v2" {
		return nil
	}
	receipt := execution.PublicationReceipt{Version: 1, ProducerAgent: agent, ActionID: action}
	receipt.EventID = execution.PublicationEventPrefix + program.Digest([]byte(k.OrganizationID+"\x00"+k.ExperimentID+"\x00"+agent+"\x00"+action))
	receipt.Ref.Version = 1
	err := tx.QueryRow(ctx, `SELECT p.decision,p.action_index,c.artifact,c.digest,c.size,c.media_type FROM proposed_actions p JOIN execution_artifacts c ON c.org=p.org AND c.run=p.run AND c.agent=p.agent AND c.action=p.action WHERE p.org=$1 AND p.run=$2 AND p.agent=$3 AND p.action=$4`, k.OrganizationID, k.ExperimentID, agent, action).Scan(&receipt.DecisionID, &receipt.ActionIndex, &receipt.Ref.ID, &receipt.Ref.SHA256, &receipt.Ref.Size, &receipt.Ref.MediaType)
	if err != nil {
		return err
	}
	if receipt.Validate() != nil {
		return core.ErrInvalid
	}
	raw, _ := json.Marshal(receipt)
	if _, err = tx.Exec(ctx, `INSERT INTO artifact_publication_receipts(org,run,agent,action,receipt) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, k.OrganizationID, k.ExperimentID, agent, action, raw); err != nil {
		return err
	}
	var stored []byte
	if err = tx.QueryRow(ctx, `SELECT receipt FROM artifact_publication_receipts WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, k.OrganizationID, k.ExperimentID, agent, action).Scan(&stored); err != nil {
		return err
	}
	if !bytes.Equal(stored, raw) {
		return core.ErrConflict
	}
	_, err = tx.Exec(ctx, `INSERT INTO artifact_receipt_schedule(org,run,agent,action,next_at,deadline) SELECT $1,$2,$3,$4,clock_timestamp(),clock_timestamp()+interval '60 seconds' WHERE NOT EXISTS(SELECT 1 FROM artifact_publication_deliveries WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4) ON CONFLICT DO NOTHING`, k.OrganizationID, k.ExperimentID, agent, action)
	return err
}
func trustedPublication(ctx context.Context, tx pgx.Tx, in program.Input) ([]byte, error) {
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT r.receipt FROM artifact_event_origins o JOIN artifact_publication_receipts r ON r.org=o.org AND r.run=o.run AND r.agent=o.agent AND r.action=o.action WHERE o.org=$1 AND o.run=$2 AND o.agent=$3 AND o.event=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.Event.ID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var receipt execution.PublicationReceipt
	if json.Unmarshal(raw, &receipt) != nil || receipt.Validate() != nil || receipt.ProducerAgent != in.AgentID || receipt.EventID != in.Event.ID || !bytes.Equal(raw, in.Event.Data) {
		return nil, core.ErrConflict
	}
	return raw, nil
}
