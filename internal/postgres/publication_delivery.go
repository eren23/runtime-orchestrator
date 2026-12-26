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

// DrainArtifacts is the artifact lane of the maintenance pass. The dispatcher
// finds it by this name. Artifact bytes stay in PostgreSQL, so only the
// publication receipts have work.
func (s *Store) DrainArtifacts(ctx context.Context) error {
	return s.DrainPublicationReceipts(ctx)
}

// DrainPublicationReceipts uses the ordinary maintenance pass. Publication
// receipts cannot hold closure forever:16 attempts or60 seconds settle a truthful
// undeliverable disposition. No delivery attempt is an artifact PUT.
func (s *Store) DrainPublicationReceipts(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `SELECT q.org,q.run,q.agent,q.action FROM artifact_receipt_schedule q JOIN experiments e ON e.org=q.org AND e.id=q.run WHERE q.next_at<=clock_timestamp() AND e.retention_phase='open' AND e.cell_id=$1 AND e.routing_generation=$2 ORDER BY q.next_at,q.org,q.run LIMIT 8`, s.cell, s.generation)
	if err != nil {
		return err
	}
	type item struct {
		core.Scope
		Agent, Action string
	}
	items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[item])
	if err != nil {
		return err
	}
	for _, i := range items {
		if err = s.deliverPublication(ctx, i.Scope, i.Agent, i.Action); err != nil {
			return err
		}
	}
	return nil
}

// deliverOwnPublications gives an awake agent the events of its new artifacts. The agent then continues in
// the same activation. A delivery that fails here stays in the schedule for the maintenance pass, so an error
// does not change the result of the step.
func (s *Store) deliverOwnPublications(ctx context.Context, a execution.Activation) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second) // The activity has 10 s. A wait for the lock of the run must not use them.
	defer cancel()
	rows, _ := s.pool.Query(ctx, `SELECT action FROM artifact_receipt_schedule WHERE org=$1 AND run=$2 AND agent=$3 ORDER BY next_at`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID)
	actions, _ := pgx.CollectRows(rows, pgx.RowTo[string])
	for _, action := range actions {
		if s.deliverPublication(ctx, a.Scope, a.AgentID, action) != nil {
			return
		}
	}
}

func (s *Store) deliverPublication(ctx context.Context, k core.Scope, agent, action string) error {
	return s.mutate(ctx, k, func(tx pgx.Tx, x core.Experiment) error {
		var attempts int
		var due, open bool // The clock of the database set both times, so it also compares them.
		var raw []byte
		err := tx.QueryRow(ctx, `SELECT q.attempts,q.next_at<=clock_timestamp(),clock_timestamp()<q.deadline,r.receipt FROM artifact_receipt_schedule q JOIN artifact_publication_receipts r USING(org,run,agent,action) WHERE q.org=$1 AND q.run=$2 AND q.agent=$3 AND q.action=$4 FOR UPDATE OF q`, k.OrganizationID, k.ExperimentID, agent, action).Scan(&attempts, &due, &open, &raw)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if !due {
			return nil
		}
		status, reason := "undeliverable", "delivery_deadline"
		if attempts < 16 && open {
			var receipt execution.PublicationReceipt
			if json.Unmarshal(raw, &receipt) != nil || receipt.Validate() != nil {
				return core.ErrInvalid
			}
			_, err = s.appendInput(ctx, tx, k, agent, execution.Submission{Version: 1, EventID: receipt.EventID, ExpectedRevision: x.Revision, Kind: "artifact.published", Data: raw}, x, true, "")
			if err == nil {
				if _, err = tx.Exec(ctx, `INSERT INTO artifact_event_origins(org,run,agent,event,action) VALUES($1,$2,$3,$4,$5)`, k.OrganizationID, k.ExperimentID, agent, receipt.EventID, action); err != nil {
					return err
				}
				status, reason = "delivered", ""
			} else if errors.Is(err, core.ErrExhausted) && attempts < 15 {
				_, err = tx.Exec(ctx, `UPDATE artifact_receipt_schedule SET attempts=attempts+1,next_at=LEAST(clock_timestamp()+interval '2 seconds',deadline) WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, k.OrganizationID, k.ExperimentID, agent, action)
				return err
			} else if errors.Is(err, core.ErrDenied) || errors.Is(err, core.ErrNotFound) || errors.Is(err, core.ErrExhausted) {
				reason = "recipient_unavailable"
			} else {
				return err
			}
		}
		if _, err = tx.Exec(ctx, `INSERT INTO artifact_publication_deliveries(org,run,agent,action,state,reason) VALUES($1,$2,$3,$4,$5,$6)`, k.OrganizationID, k.ExperimentID, agent, action, status, reason); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM artifact_receipt_schedule WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, k.OrganizationID, k.ExperimentID, agent, action)
		return err
	})
}
