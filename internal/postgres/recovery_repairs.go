package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

func (s *Store) rearmOriginal(ctx context.Context, tx pgx.Tx, c recovery.Command, proof recovery.Evidence) error {
	if c.Allowance < 1 || c.Allowance > 4 || !program.SafeID(c.Agent) {
		return core.ErrInvalid
	}
	if (c.Action == "runtime_reconcile" || c.Action == "model_reconcile") && c.Allowance != 1 {
		return core.ErrInvalid
	}
	kind, identity := "runtime", c.ID
	var state string
	var raw []byte
	if c.Action == "runtime_reconcile" || c.Action == "runtime_rearm" {
		if !program.SafeID(c.ID) {
			return core.ErrInvalid
		}
		var cleanup string
		if e := tx.QueryRow(ctx, `SELECT state,cleanup,input FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND attempt=$5`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Agent, c.ID, c.Attempt).Scan(&state, &cleanup, &raw); e != nil {
			return dbError(e)
		}
		if cleanup == "confirmed" {
			return core.ErrConflict
		}
	} else {
		kind, identity = "model", c.Attempt
		var provider string
		if e := tx.QueryRow(ctx, `SELECT state,provider_id,request FROM model_operations WHERE org=$1 AND run=$2 AND operation=$3`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt).Scan(&state, &provider, &raw); e != nil {
			return dbError(e)
		}
		var q runtimewire.GatewayRequest
		if json.Unmarshal(raw, &q) != nil || q.Agent != c.Agent || q.Key != c.Attempt || q.Scope != c.Scope {
			return core.ErrConflict
		}
		// A pass can finish a call that is over or was not sent. For a sent call it needs the ID.
		if state == "dispatched" && provider == "" {
			return core.ErrDenied
		}
	}
	if state != c.ExpectedState || program.Digest(raw) != proof.Digest {
		return core.ErrConflict
	}
	identity = c.Agent + ":" + identity
	tag, e := tx.Exec(ctx, `INSERT INTO recovery_allowances(org,run,kind,identity,granted) VALUES($1,$2,$3,$4,$5) ON CONFLICT(org,run,kind,identity) DO UPDATE SET granted=recovery_allowances.granted+$5 WHERE recovery_allowances.granted+$5<=16`, c.Scope.OrganizationID, c.Scope.ExperimentID, kind, identity, c.Allowance)
	if e != nil {
		return e
	}
	if tag.RowsAffected() != 1 {
		return core.ErrExhausted
	}
	if kind == "runtime" {
		tag, e = tx.Exec(ctx, `UPDATE runtime_cleanup_schedule SET manual_allowance=manual_allowance+$5,next_at=LEAST(next_at,clock_timestamp()) WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Agent, c.ID, c.Allowance)
	} else {
		tag, e = tx.Exec(ctx, `UPDATE model_reconcile_schedule SET manual_allowance=manual_allowance+$4,next_at=LEAST(next_at,clock_timestamp()) WHERE org=$1 AND run=$2 AND operation=$3`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt, c.Allowance)
	}
	if e != nil {
		return e
	}
	if tag.RowsAffected() != 1 {
		return core.ErrConflict
	}
	return nil
}

// The protected reference selects a persisted original adapter receipt; it
// supplies no amount. A manifest or an operator's own amount is not finality.
func (s *Store) settleOriginalRuntime(ctx context.Context, tx pgx.Tx, c recovery.Command, proof recovery.Evidence) error {
	if c.Allowance != 0 || !program.SafeID(c.Agent) || !program.SafeID(c.ID) {
		return core.ErrInvalid
	}
	var pb, ob, rb []byte
	var state string
	if e := tx.QueryRow(ctx, `SELECT placement,object,cleanup_receipt,state FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4 AND attempt=$5`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Agent, c.ID, c.Attempt).Scan(&pb, &ob, &rb, &state); e != nil {
		return dbError(e)
	}
	if state != c.ExpectedState || len(rb) == 0 || program.Digest(rb) != proof.Digest {
		return core.ErrConflict
	}
	var p runtimewire.Placement
	var o, r runtimewire.Object
	if json.Unmarshal(pb, &p) != nil || json.Unmarshal(ob, &o) != nil || json.Unmarshal(rb, &r) != nil {
		return core.ErrInvalid
	}
	if r.Binding != o.Binding || r.InputDigest != p.InputDigest || r.Binding.Attempt != c.Attempt || !r.Terminated {
		return core.ErrDenied
	}
	estimate := p.Pool.SettlementMode == "reserved_maximum_estimate" && r.CleanupComplete && !r.BillingFinal && r.SettlementKind == "reserved_maximum_estimate" && r.Usage == p.Pool.Maximum
	if !r.BillingFinal && !estimate {
		return core.ErrDenied
	}
	v, e := effectRow(tx.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt))
	if e != nil {
		return e
	}
	if !validBudget(r.Usage) {
		return core.ErrInvalid
	}
	if e = settleEffect(ctx, tx, c.Scope, c.Attempt, v, core.Succeeded, r.Usage); e != nil {
		return e
	}
	_, e = tx.Exec(ctx, `UPDATE runtime_attempts SET cleanup='confirmed' WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Agent, c.ID)
	return e
}

// settleModelMaximum ends a model operation that has no provider ID. Its outcome
// stays unknown, so the ledger records the full reservation of the operation as
// its cost, never zero. The deadline and all automatic lookups must be over.
// The command sends no request. A late write of the original stream then gets a
// conflict from the ledger.
func (s *Store) settleModelMaximum(ctx context.Context, tx pgx.Tx, x core.Experiment, c recovery.Command, proof recovery.Evidence, now time.Time) error {
	if c.Allowance != 0 || c.ID != "" || !program.SafeID(c.Agent) {
		return core.ErrInvalid
	}
	var state, provider, digest string
	var raw []byte
	var input, output, money int64
	if e := tx.QueryRow(ctx, `SELECT state,provider_id,request,config_digest,input_reserved,output_reserved,money_reserved FROM model_operations WHERE org=$1 AND run=$2 AND operation=$3`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt).Scan(&state, &provider, &raw, &digest, &input, &output, &money); e != nil {
		return dbError(e)
	}
	var q runtimewire.GatewayRequest
	if json.Unmarshal(raw, &q) != nil || q.Agent != c.Agent || q.Key != c.Attempt || q.Scope != c.Scope || q.Deadline == nil {
		return core.ErrConflict
	}
	// A provider ID gives a lookup (model_rearm). A counting or terminal operation has no unknown generation.
	if state != "dispatched" || provider != "" {
		return core.ErrDenied
	}
	if state != c.ExpectedState || program.Digest(raw) != proof.Digest {
		return core.ErrConflict
	}
	var attempts, allowance int
	if e := tx.QueryRow(ctx, `SELECT attempts,manual_allowance FROM model_reconcile_schedule WHERE org=$1 AND run=$2 AND operation=$3 FOR UPDATE`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt).Scan(&attempts, &allowance); e != nil {
		return dbError(e)
	}
	if now.Before(*q.Deadline) || attempts < 16+allowance {
		return core.ErrDenied
	}
	terminal := integration.Terminal(q, "", "model_reserved_maximum", "model_reserved_maximum", "", integration.Usage{Input: input, Output: output, Total: input + output, Micros: money})
	if e := completeModel(ctx, tx, q, digest, terminal); e != nil {
		return e
	}
	v, e := effectRow(tx.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt))
	if e != nil {
		return e
	}
	if e = settleEffect(ctx, tx, c.Scope, c.Attempt, v, core.Succeeded, terminal.Usage.Budget()); e != nil {
		return e
	}
	return s.closeAccounting(ctx, tx, x, q, terminal.Result)
}

// toolMaximum is the response of a tool call that an operator settled.
var toolMaximum = []byte(`{"disposition":"gateway_reserved_maximum"}`)

// settleToolMaximum ends a sent tool call that has no result 10 s after its deadline. An activity has 10 s, so the last
// lookup is usually over by then. Nobody knows what the tool did, and a result that comes later is a conflict. The full
// reservation is the recorded cost, never zero. A model call is refused: its ledger knows more. A call to a target that is
// not in the catalog is refused also.
func (s *Store) settleToolMaximum(ctx context.Context, tx pgx.Tx, x core.Experiment, c recovery.Command, proof recovery.Evidence, now time.Time) error {
	if c.Allowance != 0 || c.ID != "" || !program.SafeID(c.Agent) {
		return core.ErrInvalid
	}
	var raw []byte
	var state string
	var tool bool
	if e := tx.QueryRow(ctx, `SELECT a.request,a.state,EXISTS(SELECT 1 FROM execution_gateway_targets t WHERE t.target=convert_from(a.request,'UTF8')::jsonb->'Proposal'->>'target_id' AND NOT convert_from(t.configuration,'UTF8')::jsonb ? 'ConfigurationDigest') FROM gateway_attempts a WHERE a.org=$1 AND a.run=$2 AND 'gateway-'||a.action=$3 FOR UPDATE OF a`, c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt).Scan(&raw, &state, &tool); e != nil {
		return dbError(e)
	}
	var q runtimewire.GatewayRequest
	if json.Unmarshal(raw, &q) != nil || q.Agent != c.Agent || q.Key != c.Attempt || q.Scope != c.Scope || state == c.ExpectedState && program.Digest(raw) != proof.Digest {
		return core.ErrConflict
	}
	if !tool || state != "dispatched" || state != c.ExpectedState || q.Deadline == nil || now.Before(q.Deadline.Add(10*time.Second)) {
		return core.ErrDenied
	}
	v, e := effectRow(tx.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", c.Scope.OrganizationID, c.Scope.ExperimentID, c.Attempt))
	if e != nil {
		return e
	}
	if e = settleEffect(ctx, tx, c.Scope, c.Attempt, v, core.Succeeded, v.Request.Maximum); e != nil {
		return e
	}
	return s.closeAccounting(ctx, tx, x, q, runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest, Response: toolMaximum, ResponseDigest: program.Digest(toolMaximum), Usage: v.Request.Maximum})
}
