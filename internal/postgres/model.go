package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/integration"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

var _ integration.Ledger = (*Store)(nil)

func modelAdmissionValid(q runtimewire.GatewayRequest, c integration.Admission) bool {
	return q.ProgressVersion == 1 && q.Deadline != nil && program.SafeID(q.Key) && program.SafeID(q.Agent) && program.SafeID(q.Action) && len(q.Digest) == 64 && len(c.ConfigDigest) == 64 && len(c.Configuration) > 0 && len(c.Configuration) <= 16384 && program.Digest(c.Configuration) == c.ConfigDigest && c.Limits.Valid() && c.CountAllowance >= 0 && c.CountAllowance <= c.Limits.Micros
}
func readModel(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, q runtimewire.GatewayRequest, digest string) (integration.Operation, error) {
	var op integration.Operation
	var raw, terminal, configuration []byte
	var oldDigest string
	e := db.QueryRow(ctx, `SELECT request,config_digest,state,provider_id,count_allowance,terminal,configuration FROM model_operations WHERE org=$1 AND run=$2 AND operation=$3`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key).Scan(&raw, &oldDigest, &op.State, &op.ProviderID, &op.CountAllowance, &terminal, &configuration)
	if e != nil {
		return op, dbError(e)
	}
	want, _ := json.Marshal(q)
	if !bytes.Equal(raw, want) || oldDigest != digest || program.Digest(configuration) != digest {
		return op, core.ErrConflict
	}
	if terminal != nil {
		e = json.Unmarshal(terminal, &op)
	}
	return op, e
}
func (s *Store) ReadModel(ctx context.Context, q runtimewire.GatewayRequest, digest string) (integration.Operation, error) {
	if !validScope(q.Scope) {
		return integration.Operation{}, core.ErrInvalid
	}
	if e := s.checkRetainedContent(ctx, q.Scope, 17, []string{q.Key}); e != nil {
		return integration.Operation{}, e
	}
	return readModel(ctx, s.pool, q, digest)
}

// All liability mutations lock the run first, exactly like the core budget.
// The original admitted request is an authority capability, not caller claims.
func (s *Store) modelAuthority(ctx context.Context, tx pgx.Tx, x core.Experiment, q runtimewire.GatewayRequest) error {

	if x.Fenced || x.Paused || q.Deadline == nil || !time.Now().Before(*q.Deadline) {
		return core.ErrDenied
	}
	if same, e := policyUnchangedFor(ctx, tx, x, q.Agent, q.Revision); e != nil {
		return e
	} else if !same {
		return core.ErrDenied
	}
	var raw []byte
	var state, actionState, agentState string
	e := tx.QueryRow(ctx, `SELECT g.request,g.state,p.state,a.status FROM gateway_attempts g JOIN proposed_actions p ON p.org=g.org AND p.run=g.run AND p.agent=g.agent AND p.action=g.action JOIN agent_states a ON a.org=g.org AND a.run=g.run AND a.agent=g.agent WHERE g.org=$1 AND g.run=$2 AND g.agent=$3 AND g.action=$4 FOR UPDATE OF a`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Agent, q.Action).Scan(&raw, &state, &actionState, &agentState)
	if e != nil {
		return dbError(e)
	}
	want, _ := json.Marshal(q)
	if !bytes.Equal(raw, want) {
		return core.ErrConflict
	}
	if state != "dispatched" || actionState != "pending" || agentState == "blocked" || agentState == "finished" {
		return core.ErrDenied
	}
	if e := s.actionAuthority(ctx, tx, q.Scope, q.Agent, q.Action); e != nil {
		return e
	}
	policy, e := agentPolicy(ctx, tx, q.Scope, q.Agent)
	if e != nil {
		return e
	}
	var uses int64
	if e = tx.QueryRow(ctx, `SELECT gateway_uses FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Agent).Scan(&uses); e != nil {
		return e
	}
	if !policy.Allows("gateway", q.Proposal.Target) || uses > policy.GatewayUses {
		return core.ErrDenied
	}
	return nil
}
func (s *Store) BeginModel(ctx context.Context, q runtimewire.GatewayRequest, c integration.Admission) (op integration.Operation, won bool, err error) {
	if !modelAdmissionValid(q, c) {
		return op, false, core.ErrInvalid
	}
	err = s.mutate(ctx, q.Scope, func(tx pgx.Tx, x core.Experiment) error {
		old, e := readModel(ctx, tx, q, c.ConfigDigest)
		if e == nil {
			op = old
			return nil
		}
		if !errors.Is(e, core.ErrNotFound) {
			return e
		}
		if e = modelBinding(ctx, tx, q, c.ConfigDigest); e != nil {
			return e
		}
		if e = s.modelAuthority(ctx, tx, x, q); e != nil {
			return e
		}
		limits, _ := json.Marshal(c.Limits)
		if _, e = tx.Exec(ctx, `INSERT INTO model_run_usage(org,run,limits) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, q.Scope.OrganizationID, q.Scope.ExperimentID, limits); e != nil {
			return e
		}
		var prior []byte
		var calls, held, used int64
		if e = tx.QueryRow(ctx, `SELECT limits,calls,held_micros,used_micros FROM model_run_usage WHERE org=$1 AND run=$2`, q.Scope.OrganizationID, q.Scope.ExperimentID).Scan(&prior, &calls, &held, &used); e != nil {
			return e
		}
		if !bytes.Equal(prior, limits) {
			return core.ErrConflict
		}
		if calls >= c.Limits.Calls || c.CountAllowance > c.Limits.Micros-held-used || c.CountAllowance >= q.Proposal.Maximum.Micros {
			return core.ErrExhausted
		}
		raw, _ := json.Marshal(q)
		if _, e = tx.Exec(ctx, `INSERT INTO model_operations(org,run,operation,request,config_digest,state,count_allowance,configuration) VALUES($1,$2,$3,$4,$5,'counting',$6,$7)`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key, raw, c.ConfigDigest, c.CountAllowance, c.Configuration); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, `UPDATE model_run_usage SET calls=calls+1,held_micros=held_micros+$3 WHERE org=$1 AND run=$2`, q.Scope.OrganizationID, q.Scope.ExperimentID, c.CountAllowance); e != nil {
			return e
		}
		// A count quote is held uncertainty, not fabricated measured usage. It has
		// its own effect so generation settlement cannot release its liability.
		// A transport with no count call has an allowance of zero and no such effect.
		if c.CountAllowance > 0 {
			if _, e = tx.Exec(ctx, `INSERT INTO effects(org,run,operation,expected,maximum_tokens,maximum_micros,payload,state) VALUES($1,$2,$3,$4,0,$5,$6,'unknown')`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key+"-count", q.Revision, c.CountAllowance, raw); e != nil {
				return e
			}
		}
		tag, e := tx.Exec(ctx, `UPDATE effects SET maximum_micros=maximum_micros-$4 WHERE org=$1 AND run=$2 AND operation=$3 AND maximum_micros=$5 AND state='dispatched'`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key, c.CountAllowance, q.Proposal.Maximum.Micros)
		if e != nil {
			return e
		}
		if tag.RowsAffected() != 1 {
			return core.ErrConflict
		}
		if _, e = tx.Exec(ctx, `INSERT INTO model_reconcile_schedule(org,run,operation,next_at) VALUES($1,$2,$3,$4)`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key, *q.Deadline); e != nil {
			return e
		}
		if e = bindRecoveryAdmission(ctx, tx, q.Scope, "model", q.Agent, q.Key); e != nil {
			return e
		}
		generation, e := s.admissionAuthority(ctx, tx, q.Scope, "model", q.Agent, q.Key)
		if e != nil {
			return e
		}
		op = integration.Operation{State: "counting", CountAllowance: c.CountAllowance, AuthorityGeneration: generation}
		won = true
		return nil
	})
	return
}
func (s *Store) DispatchModel(ctx context.Context, q runtimewire.GatewayRequest, c integration.Admission, input, output, micros int64) (won bool, err error) {
	if !modelAdmissionValid(q, c) || input < 0 || input > c.Limits.Input || output <= 0 || output > c.Limits.Output || input > q.Proposal.Maximum.Tokens-output || micros < 0 || micros > q.Proposal.Maximum.Micros-c.CountAllowance {
		return false, core.ErrExhausted
	}
	err = s.mutate(ctx, q.Scope, func(tx pgx.Tx, x core.Experiment) error {
		op, e := readModel(ctx, tx, q, c.ConfigDigest)
		if e != nil {
			return e
		}
		if op.State != "counting" {
			return nil
		}
		if e = modelBinding(ctx, tx, q, c.ConfigDigest); e != nil {
			return e
		}
		if e = s.modelAuthority(ctx, tx, x, q); e != nil {
			return e
		}
		if _, e = s.admissionAuthority(ctx, tx, q.Scope, "model", q.Agent, q.Key); e != nil {
			return e
		}
		limits, _ := json.Marshal(c.Limits)
		var prior []byte
		var hi, ho, ui, uo, hm, um int64
		if e = tx.QueryRow(ctx, `SELECT limits,held_input,held_output,used_input,used_output,held_micros,used_micros FROM model_run_usage WHERE org=$1 AND run=$2`, q.Scope.OrganizationID, q.Scope.ExperimentID).Scan(&prior, &hi, &ho, &ui, &uo, &hm, &um); e != nil {
			return e
		}
		if !bytes.Equal(prior, limits) || op.CountAllowance != c.CountAllowance {
			return core.ErrConflict
		}
		if input > c.Limits.Input-hi-ui || output > c.Limits.Output-ho-uo || micros > c.Limits.Micros-hm-um {
			return core.ErrExhausted
		}
		if _, e = tx.Exec(ctx, `UPDATE model_run_usage SET held_input=held_input+$3,held_output=held_output+$4,held_micros=held_micros+$5 WHERE org=$1 AND run=$2`, q.Scope.OrganizationID, q.Scope.ExperimentID, input, output, micros); e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `UPDATE model_operations SET state='dispatched',input_reserved=$4,output_reserved=$5,money_reserved=$6 WHERE org=$1 AND run=$2 AND operation=$3`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key, input, output, micros)
		won = e == nil
		return e
	})
	return
}
func (s *Store) BindModelID(ctx context.Context, q runtimewire.GatewayRequest, digest, id string) error {
	if !program.SafeID(id) {
		return core.ErrInvalid
	}
	return s.mutate(ctx, q.Scope, func(tx pgx.Tx, _ core.Experiment) error {
		op, e := readModel(ctx, tx, q, digest)
		if e != nil {
			return e
		}
		if op.State != "dispatched" || op.ProviderID != "" && op.ProviderID != id {
			return core.ErrConflict
		}
		_, e = tx.Exec(ctx, `UPDATE model_operations SET provider_id=$4 WHERE org=$1 AND run=$2 AND operation=$3`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key, id)
		return e
	})
}
func (s *Store) CompleteModel(ctx context.Context, q runtimewire.GatewayRequest, digest string, terminal integration.Operation) error {
	if terminal.State != "terminal" || terminal.Result.Key != q.Key || terminal.Result.Digest != q.Digest || len(terminal.Result.Response) > 16384 || !json.Valid(terminal.Result.Response) || program.Digest(terminal.Result.Response) != terminal.Result.ResponseDigest || terminal.Usage.Total < 0 || terminal.Usage.Micros < 0 || terminal.Result.Usage != terminal.Usage.Budget() {
		return core.ErrInvalid
	}
	return s.mutate(ctx, q.Scope, func(tx pgx.Tx, _ core.Experiment) error {
		return completeModel(ctx, tx, q, digest, terminal)
	})
}

// completeModel writes the terminal record of an operation in the transaction of
// the caller. The operator settlement of recovery_repairs.go uses it too.
// It does not check the shape of terminal: each caller must give a terminal record
// that passes the checks of CompleteModel.
func completeModel(ctx context.Context, tx pgx.Tx, q runtimewire.GatewayRequest, digest string, terminal integration.Operation) error {
	old, e := readModel(ctx, tx, q, digest)
	if e != nil {
		return e
	}
	terminal.CountAllowance = old.CountAllowance
	if old.State == "terminal" {
		a, _ := json.Marshal(old)
		b, _ := json.Marshal(terminal)
		if !bytes.Equal(a, b) {
			return core.ErrConflict
		}
		return nil
	}
	if old.ProviderID != terminal.ProviderID || terminal.Status == "rejected" && old.State != "counting" {
		return core.ErrConflict
	}
	var input, output, money int64
	if e = tx.QueryRow(ctx, `SELECT input_reserved,output_reserved,money_reserved FROM model_operations WHERE org=$1 AND run=$2 AND operation=$3`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key).Scan(&input, &output, &money); e != nil {
		return e
	}
	if terminal.Usage.Input < 0 || terminal.Usage.Output < 0 || terminal.Usage.Input > input || terminal.Usage.Output > output || terminal.Usage.Micros > money {
		return core.ErrExhausted
	}
	if _, e = tx.Exec(ctx, `UPDATE model_run_usage SET held_input=held_input-$3,held_output=held_output-$4,held_micros=held_micros-$5,used_input=used_input+$6,used_output=used_output+$7,used_micros=used_micros+$8 WHERE org=$1 AND run=$2`, q.Scope.OrganizationID, q.Scope.ExperimentID, input, output, money, terminal.Usage.Input, terminal.Usage.Output, terminal.Usage.Micros); e != nil {
		return e
	}
	raw, _ := json.Marshal(terminal)
	_, e = tx.Exec(ctx, `UPDATE model_operations SET state='terminal',terminal=$4 WHERE org=$1 AND run=$2 AND operation=$3`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key, raw)
	return e
}

// RejectModel proves no count/generation ownership exists before recording a
// local terminal rejection. A concurrent winner always wins over this proof.
func (s *Store) RejectModel(ctx context.Context, q runtimewire.GatewayRequest, c integration.Admission, terminal integration.Operation) (op integration.Operation, err error) {
	if !modelAdmissionValid(q, c) || q.ProgressVersion != 1 || q.Deadline == nil || terminal.State != "terminal" || terminal.Status != "rejected" || terminal.Usage.Total != 0 || terminal.Usage.Micros != 0 {
		return op, core.ErrInvalid
	}
	err = s.mutate(ctx, q.Scope, func(tx pgx.Tx, _ core.Experiment) error {
		old, e := readModel(ctx, tx, q, c.ConfigDigest)
		if e == nil {
			op = old
			return nil
		}
		if !errors.Is(e, core.ErrNotFound) {
			return e
		}
		if e = modelBinding(ctx, tx, q, c.ConfigDigest); e != nil {
			return e
		}
		var raw []byte
		var state string
		if e = tx.QueryRow(ctx, `SELECT request,state FROM gateway_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Agent, q.Action).Scan(&raw, &state); e != nil {
			return dbError(e)
		}
		want, _ := json.Marshal(q)
		if !bytes.Equal(raw, want) || state != "dispatched" {
			return core.ErrConflict
		}
		data, _ := json.Marshal(terminal)
		if _, e = tx.Exec(ctx, `INSERT INTO model_operations(org,run,operation,request,config_digest,state,count_allowance,terminal,configuration) VALUES($1,$2,$3,$4,$5,'terminal',0,$6,$7)`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key, raw, c.ConfigDigest, data, c.Configuration); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, `INSERT INTO model_reconcile_schedule(org,run,operation,next_at) VALUES($1,$2,$3,$4)`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Key, *q.Deadline); e != nil {
			return e
		}
		op = terminal
		return nil
	})
	return
}

func modelBinding(ctx context.Context, tx pgx.Tx, q runtimewire.GatewayRequest, digest string) error {
	var raw []byte
	if e := tx.QueryRow(ctx, `SELECT configuration FROM execution_gateway_targets WHERE target=$1`, q.Proposal.Target).Scan(&raw); e != nil {
		return dbError(e)
	}
	var cfg runtimewire.GatewayConfig
	if json.Unmarshal(raw, &cfg) != nil {
		return core.ErrInvalid
	}
	if cfg.ConfigurationDigest != digest || cfg.Revision != q.Proposal.Revision || cfg.ProgressVersion != 1 || !cfg.Reconcile || cfg.DeadlineSeconds <= 0 {
		return core.ErrConflict
	}
	if q.Proposal.Maximum.Micros > cfg.Maximum.Micros || q.Proposal.Maximum.Tokens > cfg.Maximum.Tokens {
		return core.ErrDenied
	}
	for _, org := range cfg.Organizations {
		if org == q.Scope.OrganizationID {
			return nil
		}
	}
	return core.ErrDenied
}

func (s *Store) FreshModelAuthority(ctx context.Context, q runtimewire.GatewayRequest, generation uint64) error {
	if generation == 0 {
		return core.ErrDenied
	}
	return s.checkAdmissionFresh(ctx, q.Scope, "model", q.Agent, q.Key, generation)
}
