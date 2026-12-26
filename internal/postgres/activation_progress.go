package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
	"time"
)

// Read the immutable registration instead of changing manifest-covered rows.
// Old registrations omit the field and retain their exact accepted bytes.
func registrationProgressVersion(ctx context.Context, tx pgx.Tx, k core.Scope, agent string) (int, error) {
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT request FROM execution_registrations WHERE org=$1 AND run=$2 AND convert_from(receipt,'UTF8')::jsonb->>'agent_id'=$3`, k.OrganizationID, k.ExperimentID, agent).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var record struct{ Request execution.Registration }
	if json.Unmarshal(raw, &record) != nil || (record.Request.ProgressVersion != 0 && record.Request.ProgressVersion != 1) {
		return 0, core.ErrInvalid
	}
	return record.Request.ProgressVersion, nil
}
func storedInputActivation(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, in program.Input) (execution.Activation, error) {
	var a execution.Activation
	var raw []byte
	err := q.QueryRow(ctx, `SELECT intent FROM agent_activations WHERE org=$1 AND run=$2 AND agent=$3 AND generation=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.ActivationGeneration).Scan(&raw)
	if err != nil {
		return a, err
	}
	if json.Unmarshal(raw, &a) != nil || a.Validate() != nil || a.ID() != in.ActivationID || a.Scope != in.Scope || a.AgentID != in.AgentID || a.Generation != in.ActivationGeneration || a.CellID != in.CellID || a.RoutingGeneration != in.RoutingGeneration {
		return a, core.ErrConflict
	}
	return a, nil
}

// Cap every v1 operation to its immutable configured run/step grant.
// Reference trial durations belong to application configuration.
func progressTrialDeadline(ctx context.Context, tx pgx.Tx, k core.Scope, agent, decision string) (time.Time, error) {
	_, deadline, ok, err := stepGrant(ctx, tx, k, agent, decision)
	if err != nil {
		return deadline, err
	}
	if !ok {
		return deadline, core.ErrDenied
	}
	return deadline, nil
}
