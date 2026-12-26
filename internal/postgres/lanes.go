package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
)

type Lane string

const (
	CommandLane     Lane = "command"
	InspectionLane  Lane = "inspection"
	ControlLane     Lane = "control"
	ExecutionLane   Lane = "execution"
	MaintenanceLane Lane = "maintenance"
	AdminLane       Lane = "admin"
)

func OpenLane(ctx context.Context, url, cell string, generation uint64, lane Lane) (*Store, error) {
	cap := int32(0)
	switch lane {
	case CommandLane, InspectionLane, ControlLane:
		cap = 2
	case ExecutionLane:
		cap = 4
	case MaintenanceLane, AdminLane:
		cap = 1
	default:
		return nil, core.ErrInvalid
	}
	if !validID(cell) || generation == 0 || !revision(generation) {
		return nil, core.ErrInvalid
	}
	s, err := openCapped(ctx, url, cap)
	if err != nil {
		return nil, err
	}
	s.cell = cell
	s.generation = generation
	return s, nil
}

// All roles sharing a product ledger bind one declared maximum-replica budget.
// A combined/split mismatch cannot silently spend the same reservation twice.
func (s *Store) ConfigureCapacityBudget(ctx context.Context, b capacity.Budget) error {
	if _, err := b.Validate(); err != nil {
		return err
	}
	raw, err := json.Marshal(b)
	if err != nil {
		return err
	}
	if _, err = s.pool.Exec(ctx, `INSERT INTO capacity_configuration(singleton,configuration) VALUES(true,$1) ON CONFLICT DO NOTHING`, raw); err != nil {
		return err
	}
	var stored []byte
	if err = s.pool.QueryRow(ctx, `SELECT configuration FROM capacity_configuration WHERE singleton`).Scan(&stored); err != nil {
		return err
	}
	if !bytes.Equal(raw, stored) {
		return core.ErrConflict
	}
	return nil
}
