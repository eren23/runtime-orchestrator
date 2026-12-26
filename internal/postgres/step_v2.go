package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
)

// One indexed read of immutable prior decision evidence carries the selection.
// Neither application state nor an event kind can replace a manifest.
func selectedInputManifest(ctx context.Context, tx pgx.Tx, in program.Input) ([]byte, error) {
	if in.Program == nil {
		return nil, core.ErrInvalid
	}
	var ib, ob []byte
	err := tx.QueryRow(ctx, `SELECT input,output FROM agent_decisions WHERE org=$1 AND run=$2 AND agent=$3 AND cursor<$4 ORDER BY cursor DESC LIMIT 1`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.Cursor).Scan(&ib, &ob)
	if errors.Is(err, pgx.ErrNoRows) {
		return bytes.Clone(in.Program.InputManifest), nil
	}
	if err != nil {
		return nil, err
	}
	prior, _, err := decodeDecisionInput(ib)
	if err != nil {
		return nil, err
	}
	out, _, err := decodeDecisionOutput(ob)
	if err != nil {
		return nil, err
	}
	if out.NextInputManifest != nil {
		return bytes.Clone(out.NextInputManifest), nil
	}
	return bytes.Clone(prior.InputManifest), nil
}

// trustedSender returns the agent that sent the message event of the input. The dispatch of the message stored it in the
// row of the event. An event of the API and an event from before this field have no sender. A runner refuses a field that
// it does not know, so only a program that asks for the sender gets it.
func trustedSender(ctx context.Context, tx pgx.Tx, in program.Input) (string, error) {
	if in.Program == nil || !in.Program.MessageSender {
		return "", nil
	}
	var raw []byte
	if err := tx.QueryRow(ctx, `SELECT receipt FROM agent_inbox WHERE org=$1 AND run=$2 AND agent=$3 AND event=$4`, in.Scope.OrganizationID, in.Scope.ExperimentID, in.AgentID, in.Event.ID).Scan(&raw); err != nil {
		return "", err
	}
	var receipt execution.Receipt
	err := json.Unmarshal(raw, &receipt)
	return receipt.Sender, err
}
func (s *Store) runtimeInputBytes(ctx context.Context, in program.Input) ([]byte, error) {
	if in.Version != 2 {
		return runtimewire.InputBytes(in), nil
	}
	if err := s.shared(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error { return s.runtimeInputAuthority(ctx, tx, x, in) }); err != nil {
		return nil, err
	}
	bundle, err := s.ResolveInputManifest(ctx, in, in.InputManifest)
	if err != nil {
		return nil, err
	}
	return inputbundle.StepBytesV2(in, bundle)
}
func runtimeInputMatches(in program.Input, raw []byte) bool {
	if in.Version != 2 {
		return bytes.Equal(raw, runtimewire.InputBytes(in))
	}
	actual, _, err := inputbundle.DecodeStepV2(raw)
	return err == nil && bytes.Equal(runtimewire.InputBytes(actual), runtimewire.InputBytes(in))
}
func (s *Store) runtimeInputAuthority(ctx context.Context, tx pgx.Tx, x core.Experiment, in program.Input) error {
	if e := refuseLegacyCalibration(ctx, tx, in.Scope); e != nil {
		return e
	}
	if e := runtimeAuthority(ctx, tx, x, in); e != nil {
		return e
	}
	if e := s.grantAuthority(ctx, tx, in.Scope, in.AgentID, in.DecisionID); e != nil {
		return e
	}

	if in.Version != 2 {
		return nil
	}
	receipt, err := trustedPublication(ctx, tx, in)
	if err != nil || !bytes.Equal(receipt, in.PublicationReceipt) {
		return core.ErrDenied
	}
	sender, err := trustedSender(ctx, tx, in)
	if err != nil || sender != in.MessageSender {
		return core.ErrDenied
	}
	selected, err := selectedInputManifest(ctx, tx, in)
	if err != nil || !bytes.Equal(selected, in.InputManifest) {
		return core.ErrDenied
	}
	manifest, err := inputbundle.DecodeInputManifest(in.InputManifest)
	if err != nil {
		return err
	}
	return inputManifestAuthority(ctx, tx, x, in, manifest)
}
