package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/jackc/pgx/v5"
	"time"
)

// Operator inspection only. Delivered means durable inbox acceptance, never
// proof that the program consumed or acted upon the receipt.
func (s *Store) publicationReceiptMetadata(ctx context.Context, k core.Scope, agent string, action execution.Action) (map[string]any, error) {
	if action.Proposal.Kind != "artifact" {
		return nil, nil
	}
	producer, err := s.Agent(ctx, k, agent)
	if err != nil {
		return nil, err
	}
	if producer.ProgramVersion != "oci-step/v2" {
		return nil, nil
	}
	var raw []byte
	var state, reason *string
	var attempts *int
	var next, deadline *time.Time
	err = s.pool.QueryRow(ctx, `SELECT r.receipt,d.state,d.reason,q.attempts,q.next_at,q.deadline FROM artifact_publication_receipts r LEFT JOIN artifact_publication_deliveries d USING(org,run,agent,action) LEFT JOIN artifact_receipt_schedule q USING(org,run,agent,action) WHERE r.org=$1 AND r.run=$2 AND r.agent=$3 AND r.action=$4`, k.OrganizationID, k.ExperimentID, agent, action.ID).Scan(&raw, &state, &reason, &attempts, &next, &deadline)
	if errors.Is(err, pgx.ErrNoRows) {
		if action.Status == "delivered" {
			return nil, s.contentFailure(ctx, k, "missing")
		}
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err = s.checkRetainedContent(ctx, k, 23, []string{agent, action.ID}); err != nil {
		return nil, err
	}
	var receipt execution.PublicationReceipt
	if json.Unmarshal(raw, &receipt) != nil || receipt.Validate() != nil || receipt.ProducerAgent != agent || receipt.ActionID != action.ID || receipt.DecisionID != action.DecisionID || receipt.ActionIndex != int(action.Sequence%32) {
		return nil, s.contentFailure(ctx, k, "corrupt")
	}
	delivery := map[string]any{}
	if state != nil {
		if attempts != nil || reason == nil {
			return nil, s.contentFailure(ctx, k, "corrupt")
		}
		if err = s.checkRetainedContent(ctx, k, 25, []string{agent, action.ID}); err != nil {
			return nil, err
		}
		delivery["state"] = *state
		delivery["reason"] = *reason
		if *state == "delivered" {
			if err = s.checkRetainedContent(ctx, k, 24, []string{agent, receipt.EventID}); err != nil {
				return nil, err
			}
			delivery["meaning"] = "durable_inbox_acceptance"
		}
	} else {
		if attempts == nil || next == nil || deadline == nil {
			return nil, s.contentFailure(ctx, k, "missing")
		}
		delivery = map[string]any{"state": "pending", "automatic_attempts": *attempts, "maximum_attempts": 16, "next_at": next.UTC(), "deadline": deadline.UTC()}
	}
	if err = s.contentGuard(ctx, k); err != nil {
		return nil, err
	}
	return map[string]any{"receipt": receipt, "delivery": delivery}, nil
}
