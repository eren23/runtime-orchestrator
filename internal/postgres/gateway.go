package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"time"
)

func (s *Store) ConfigureGateways(ctx context.Context, configs []runtimewire.GatewayConfig) error {
	if len(configs) > 32 {
		return core.ErrInvalid
	}
	m := map[string]runtimewire.GatewayConfig{}
	for _, c := range configs {
		if c.DeadlineSeconds < 0 || c.DeadlineSeconds > 600 || c.DeadlineSeconds > 0 && c.ProgressVersion != 1 || c.ConfigurationDigest != "" && len(c.ConfigurationDigest) != 64 {
			return core.ErrInvalid
		}
		if (c.ProgressVersion != 0 && c.ProgressVersion != 1) || !program.SafeID(c.ID) || !program.SafeID(c.Revision) || c.Transport == nil || !validBudget(c.Maximum) || c.Maximum.Micros <= 0 || len(c.Organizations) == 0 || len(c.Organizations) > 1000 {
			return core.ErrInvalid
		}
		if c.ProgressVersion == 1 {
			if _, ok := c.Transport.(runtimewire.GatewayProgressTransport); !ok {
				return core.ErrInvalid
			}
		}
		if _, ok := m[c.ID]; ok {
			return core.ErrConflict
		}
		c.Organizations = append([]string(nil), c.Organizations...)
		raw, _ := json.Marshal(struct {
			ID, Revision        string
			Organizations       []string
			Maximum             core.Budget
			Reconcile           bool
			ProgressVersion     int    `json:",omitempty"`
			DeadlineSeconds     int    `json:",omitempty"`
			ConfigurationDigest string `json:",omitempty"`
		}{c.ID, c.Revision, c.Organizations, c.Maximum, c.Reconcile, c.ProgressVersion, c.DeadlineSeconds, c.ConfigurationDigest})
		if _, e := s.pool.Exec(ctx, `INSERT INTO execution_gateway_targets(target,configuration) VALUES($1,$2) ON CONFLICT DO NOTHING`, c.ID, raw); e != nil {
			return e
		}
		var prior []byte
		if e := s.pool.QueryRow(ctx, `SELECT configuration FROM execution_gateway_targets WHERE target=$1`, c.ID).Scan(&prior); e != nil {
			return e
		}
		if !bytes.Equal(prior, raw) {
			return core.ErrConflict
		}
		m[c.ID] = c
	}
	s.gateways = m
	return nil
}
func (s *Store) gatewayConfig(k core.Scope, g *program.Gateway) (runtimewire.GatewayConfig, error) {
	var c runtimewire.GatewayConfig
	if g == nil || g.Validate() != nil {
		return c, core.ErrInvalid
	}
	c, ok := s.gateways[g.Target]
	if !ok || c.Revision != g.Revision || g.Maximum.Tokens > c.Maximum.Tokens || g.Maximum.Micros > c.Maximum.Micros {
		return c, core.ErrDenied
	}
	for _, org := range c.Organizations {
		if org == k.OrganizationID {
			return c, nil
		}
	}
	return c, core.ErrDenied
}
func (s *Store) gatewayAuthority(ctx context.Context, tx pgx.Tx, x core.Experiment, a execution.Activation, p program.Action) error {

	if x.Fenced || x.Paused {
		return core.ErrDenied
	}
	_, state, e := activationRow(ctx, tx, a)
	if e != nil {
		return e
	}
	if state == "closed" || state == "blocked" {
		return core.ErrDenied
	}
	if e := s.actionAuthority(ctx, tx, a.Scope, a.AgentID, p.ID); e != nil {
		return e
	}
	policy, e := agentPolicy(ctx, tx, a.Scope, a.AgentID)
	if e != nil {
		return e
	}
	if !policy.Allows("gateway", p.Gateway.Target) || !policy.Allows("message", p.Recipient) {
		return core.ErrDenied
	}
	var raw []byte
	var status, decision string
	if e = tx.QueryRow(ctx, `SELECT payload,state,decision FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4 FOR UPDATE`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID).Scan(&raw, &status, &decision); e != nil {
		return dbError(e)
	}
	if !bytes.Equal(raw, actionBytes(p)) || status != "pending" {
		return core.ErrConflict
	}
	_, deadline, now, e := limits(ctx, tx, a.Scope)
	if e != nil {
		return e
	}
	_, grantDeadline, ok, e := stepGrant(ctx, tx, a.Scope, a.AgentID, decision)
	if e != nil {
		return e
	}
	if ok {
		deadline = grantDeadline
	}
	if !now.Before(deadline) {
		return core.ErrDenied
	}
	return nil
}
func (s *Store) dispatchGateway(ctx context.Context, a execution.Activation, p program.Action) (bool, error) {
	cfg, e := s.gatewayConfig(a.Scope, p.Gateway)
	if e != nil {
		return false, e
	}
	if cfg.ProgressVersion != a.ProgressVersion {
		return false, core.ErrDenied
	}
	request, resultBytes, state, e := s.reserveGateway(ctx, a, p)
	if e != nil {
		return false, e
	}
	won := false
	if resultBytes == nil {
		if state == "reserved" {
			e = s.mutate(ctx, a.Scope, func(tx pgx.Tx, x core.Experiment) error {
				if e := s.gatewayAuthority(ctx, tx, x, a, p); e != nil {
					return e
				}
				// Reservation charged this use already. Recheck the current cumulative
				// allowance without charging again; a positive cap reduction can revoke it.
				policy, e := agentPolicy(ctx, tx, a.Scope, a.AgentID)
				if e != nil {
					return e
				}
				var used int64
				if e = tx.QueryRow(ctx, `SELECT gateway_uses FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID).Scan(&used); e != nil {
					return e
				}
				if used > policy.GatewayUses {
					return core.ErrExhausted
				}
				tag, e := tx.Exec(ctx, `UPDATE gateway_attempts SET state='dispatched' WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4 AND state='reserved'`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID)
				if e != nil {
					return e
				}
				won = tag.RowsAffected() == 1
				if won {
					_, e = tx.Exec(ctx, `UPDATE effects SET state='dispatched' WHERE org=$1 AND run=$2 AND operation=$3 AND state='reserved'`, a.Scope.OrganizationID, a.Scope.ExperimentID, request.Key)
				}
				return e
			})
			if e != nil {
				return false, e
			}
		}
		if won {
			if e = s.checkActionFresh(ctx, a.Scope, a.AgentID, p.ID); e != nil {
				return false, e
			}
		}
		if !won {
			raw, _ := json.Marshal(request)
			if e = s.originalTransport(ctx, a.Scope, a.AgentID, request.Key, state, program.Digest(raw), "gateway_lookup_only"); e != nil {
				return false, e
			}
		}
		var result runtimewire.GatewayResult
		if a.ProgressVersion == 1 {
			result, e = gatewayProgressCall(ctx, cfg, request, won)
		} else if won {
			result, e = cfg.Transport.Invoke(ctx, request)
		} else if cfg.Reconcile {
			result, e = cfg.Transport.Lookup(ctx, request)
		} else {
			return false, runtimewire.ErrUnknown
		}
		if e != nil {
			if a.ProgressVersion == 1 {
				return false, e
			}
			_ = s.MarkUnknown(ctx, a.Scope, request.Key)
			return false, runtimewire.ErrUnknown
		}
		if result.Key != request.Key || result.Digest != request.Digest || len(result.Response) > 16384 || !json.Valid(result.Response) || program.Digest(result.Response) != result.ResponseDigest || !validBudget(result.Usage) || result.Usage.Tokens > request.Proposal.Maximum.Tokens || result.Usage.Micros > request.Proposal.Maximum.Micros {
			return false, core.ErrInvalid
		}
		resultBytes, _ = json.Marshal(result)
		tag, e := s.pool.Exec(ctx, `UPDATE gateway_attempts SET result=$5,state='result' WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4 AND result IS NULL`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID, resultBytes)
		if e != nil {
			return false, e
		}
		if tag.RowsAffected() == 0 {
			var old []byte
			if e = s.pool.QueryRow(ctx, `SELECT result FROM gateway_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID).Scan(&old); e != nil {
				return false, e
			}
			if !bytes.Equal(old, resultBytes) {
				return false, core.ErrConflict
			}
		}
	}
	var result runtimewire.GatewayResult
	if e = json.Unmarshal(resultBytes, &result); e != nil {
		return false, e
	}
	if e = s.Settle(ctx, a.Scope, request.Key, core.Succeeded, result.Usage); e != nil {
		return false, e
	}
	e = s.shared(ctx, a.Scope, func(tx pgx.Tx, x core.Experiment) error {
		// Recipient locking follows local message dispatch's sorted lock order.
		rows, e := tx.Query(ctx, `SELECT agent FROM agent_states WHERE org=$1 AND run=$2 AND (agent=$3 OR agent=$4) ORDER BY agent COLLATE "C" FOR UPDATE`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.Recipient)
		if e != nil {
			return e
		}
		for rows.Next() {
		}
		e = rows.Err()
		rows.Close()
		if e != nil {
			return e
		}
		var status string
		if e = tx.QueryRow(ctx, `SELECT state FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID).Scan(&status); e != nil {
			return e
		}
		if status != "pending" {
			return nil
		}
		if request.Deadline != nil && !time.Now().Before(*request.Deadline) {
			e = core.ErrDenied
		} else {
			e = s.gatewayAuthority(ctx, tx, x, a, p)
		}
		if e != nil {
			if errors.Is(e, core.ErrDenied) || errors.Is(e, core.ErrConflict) {
				_, e = tx.Exec(ctx, `UPDATE proposed_actions SET state='fenced',reason='gateway_result_quarantined' WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID)
				return e
			}
			return e
		}
		// Delivery is bounded by the recipient's version. The verified full
		// response and paid usage above remain immutable in gateway_attempts;
		// an inline mismatch never turns known work into unknown/recreated work.
		response, reason := result.Response, ""
		var recipientVersion string
		if e = tx.QueryRow(ctx, `SELECT program_version FROM agent_states WHERE org=$1 AND run=$2 AND agent=$3`, a.Scope.OrganizationID, a.Scope.ExperimentID, p.Recipient).Scan(&recipientVersion); e != nil {
			return dbError(e)
		}
		if recipientVersion == "oci-step/v2" && len(response) > program.MaxEventV2 {
			reason = "observation_too_large"
			response, _ = json.Marshal(struct {
				Version        int    `json:"version"`
				Status         string `json:"status"`
				ResponseDigest string `json:"response_digest"`
				ResponseBytes  int    `json:"response_bytes"`
			}{2, reason, result.ResponseDigest, len(result.Response)})
		}
		sub := execution.Submission{Version: 1, EventID: p.ID, ExpectedRevision: x.Revision, Kind: "gateway_result", Data: response}
		if _, e = s.appendInput(ctx, tx, a.Scope, p.Recipient, sub, x, true, ""); e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `UPDATE proposed_actions SET state='delivered',reason=CASE WHEN $5<>'' THEN $5 ELSE reason END WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID, reason)
		return e
	})
	if e == nil {
		_, e = s.pool.Exec(ctx, `DELETE FROM model_reconcile_schedule q USING model_operations o WHERE q.org=$1 AND q.run=$2 AND q.operation=$3 AND o.org=q.org AND o.run=q.run AND o.operation=q.operation AND o.state='terminal'`, a.Scope.OrganizationID, a.Scope.ExperimentID, request.Key)
	}
	return false, e
}

// reserveGateway is the committed admission boundary used before external dispatch.
func (s *Store) reserveGateway(ctx context.Context, a execution.Activation, p program.Action) (runtimewire.GatewayRequest, []byte, string, error) {
	var request runtimewire.GatewayRequest
	var resultBytes []byte
	var state string
	e := s.mutate(ctx, a.Scope, func(tx pgx.Tx, x core.Experiment) error {
		var raw []byte
		e := tx.QueryRow(ctx, `SELECT request,result,state FROM gateway_attempts WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4 FOR UPDATE`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID).Scan(&raw, &resultBytes, &state)
		if e == nil {
			if e = json.Unmarshal(raw, &request); e != nil {
				return e
			}
			if request.Digest != program.Digest(actionBytes(p)) {
				return core.ErrConflict
			}
			return nil
		}
		if !errors.Is(e, pgx.ErrNoRows) {
			return e
		}
		if e = s.gatewayAuthority(ctx, tx, x, a, p); e != nil {
			return e
		}
		policy, e := agentPolicy(ctx, tx, a.Scope, a.AgentID)
		if e != nil {
			return e
		}
		m := p.Gateway.Maximum
		if m.Tokens > x.Limit.Tokens-x.Used.Tokens-x.Reserved.Tokens || m.Micros > x.Limit.Micros-x.Used.Micros-x.Reserved.Micros {
			return core.ErrExhausted
		}
		tag, e := tx.Exec(ctx, `UPDATE agent_states SET gateway_uses=gateway_uses+1 WHERE org=$1 AND run=$2 AND agent=$3 AND gateway_uses<$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, policy.GatewayUses)
		if e != nil {
			return e
		}
		if tag.RowsAffected() != 1 {
			return core.ErrExhausted
		}
		request = runtimewire.GatewayRequest{Scope: a.Scope, Agent: a.AgentID, Action: p.ID, Key: "gateway-" + p.ID, Digest: program.Digest(actionBytes(p)), Revision: x.Revision, Proposal: *p.Gateway}
		if a.ProgressVersion == 1 {
			var decision string
			if e = tx.QueryRow(ctx, `SELECT decision FROM proposed_actions WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID).Scan(&decision); e != nil {
				return e
			}
			deadline, e := progressTrialDeadline(ctx, tx, a.Scope, a.AgentID, decision)
			if e != nil {
				return e
			}
			if seconds := s.gateways[p.Gateway.Target].DeadlineSeconds; seconds > 0 {
				var now time.Time
				if e = tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); e != nil {
					return e
				}
				ceiling := now.Add(time.Duration(seconds) * time.Second)
				if ceiling.Before(deadline) {
					deadline = ceiling
				}
			}
			request.ProgressVersion = 1
			request.Deadline = &deadline
		}
		raw, _ = json.Marshal(request)
		if _, e = tx.Exec(ctx, `INSERT INTO gateway_attempts(org,run,agent,action,request) VALUES($1,$2,$3,$4,$5)`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID, raw); e != nil {
			return e
		}
		if _, e = tx.Exec(ctx, `INSERT INTO effects(org,run,operation,expected,maximum_tokens,maximum_micros,payload,state) VALUES($1,$2,$3,$4,$5,$6,$7,'reserved')`, a.Scope.OrganizationID, a.Scope.ExperimentID, request.Key, x.Revision, m.Tokens, m.Micros, raw); e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `UPDATE experiments SET reserved_tokens=reserved_tokens+$3,reserved_micros=reserved_micros+$4 WHERE org=$1 AND id=$2`, a.Scope.OrganizationID, a.Scope.ExperimentID, m.Tokens, m.Micros)
		state = "reserved"
		return e
	})
	return request, resultBytes, state, e
}
