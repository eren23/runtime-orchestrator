package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/integration"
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
	if e := s.gatewayRoute(ctx, tx, a.Scope, a.AgentID, p); e != nil {
		return e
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

// gatewayRoute says that the agent may still use the gateway and that the recipient may get the result.
func (s *Store) gatewayRoute(ctx context.Context, tx pgx.Tx, k core.Scope, agent string, p program.Action) error {
	if e := s.actionAuthority(ctx, tx, k, agent, p.ID); e != nil {
		return e
	}
	policy, e := agentPolicy(ctx, tx, k, agent)
	if e != nil {
		return e
	}
	if !policy.Allows("gateway", p.Gateway.Target) || !policy.Allows("message", p.Recipient) {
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
	if resultBytes == nil && state == "reserved" {
		if won, resultBytes, e = s.claimGateway(ctx, a, p, cfg, request); e != nil {
			return false, e
		}
	}
	var result runtimewire.GatewayResult
	if resultBytes != nil {
		if e = json.Unmarshal(resultBytes, &result); e != nil {
			return false, e
		}
		// An older version saved a result before its cost. For all other results, this changes nothing.
		e = s.Settle(ctx, a.Scope, request.Key, core.Succeeded, result.Usage)
	} else {
		result, e = s.gatewayResult(ctx, a, cfg, request, state, won)
		if errors.Is(e, errReplyLost) {
			return false, s.deliverLostReply(ctx, request, cfg.ConfigurationDigest)
		}
		if e == nil {
			e = s.saveResult(ctx, request, result)
		}
	}
	if e != nil {
		return false, e
	}
	e = s.shared(ctx, a.Scope, func(tx pgx.Tx, x core.Experiment) error {
		if cfg.DeadlineSeconds > 0 {
			return s.deliverOutcome(ctx, tx, x, request, result.Response)
		}
		return s.deliverGateway(ctx, tx, x, request, result.Response, func(p program.Action) error {
			if request.Deadline != nil && !time.Now().Before(*request.Deadline) {
				return core.ErrDenied
			}
			live := x
			live.Paused = false // A pause stops new calls. It does not stop the result of a call that is over.
			return s.gatewayAuthority(ctx, tx, live, a, p)
		})
	})
	if e == nil {
		_, e = s.pool.Exec(ctx, `DELETE FROM model_reconcile_schedule q USING model_operations o WHERE q.org=$1 AND q.run=$2 AND q.operation=$3 AND o.org=q.org AND o.run=q.run AND o.operation=q.operation AND o.state='terminal'`, a.Scope.OrganizationID, a.Scope.ExperimentID, request.Key)
	}
	return false, e
}

// gatewayResult sends the one request of the call, or looks for its result. Each model gateway has a time limit. A tool can
// have one. At the time limit, callOutcome gives the end of the call.
func (s *Store) gatewayResult(ctx context.Context, a execution.Activation, cfg runtimewire.GatewayConfig, q runtimewire.GatewayRequest, state string, won bool) (result runtimewire.GatewayResult, e error) {
	if won {
		e = s.checkActionFresh(ctx, a.Scope, a.AgentID, q.Action)
	} else {
		raw, _ := json.Marshal(q)
		e = s.originalTransport(ctx, a.Scope, a.AgentID, q.Key, state, program.Digest(raw), "gateway_lookup_only")
	}
	if e != nil {
		return result, e
	}
	if a.ProgressVersion == 1 {
		result, e = gatewayProgressCall(ctx, cfg, q, won)
		if e != nil && cfg.DeadlineSeconds > 0 {
			result, e = s.callOutcome(ctx, cfg, q, e)
		}
		var open *runtimewire.ProgressError
		if errors.As(e, &open) {
			open.Progress.Operation = q.Key
		}
		return result, e
	}
	switch {
	case won:
		result, e = cfg.Transport.Invoke(ctx, q)
	case cfg.Reconcile:
		result, e = cfg.Transport.Lookup(ctx, q)
	default:
		return result, runtimewire.ErrUnknown
	}
	if e != nil {
		_ = s.MarkUnknown(ctx, a.Scope, q.Key)
		return result, runtimewire.ErrUnknown
	}
	return result, nil
}

// saveResult records the result of a call with its cost. A saved result never changes. A tool can have no lookup, so the
// result does not depend on the time that is left for the activity.
func (s *Store) saveResult(ctx context.Context, q runtimewire.GatewayRequest, r runtimewire.GatewayResult) error {
	if e := validResult(q, r); e != nil {
		return e
	}
	raw, _ := json.Marshal(r)
	ctx, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	return s.effectMutation(ctx, q.Scope, q.Key, func(tx pgx.Tx, _ core.Experiment, v core.Effect) error {
		var saved []byte
		if e := tx.QueryRow(ctx, `UPDATE gateway_attempts SET result=COALESCE(result,$5),state='result' WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4 RETURNING result`, q.Scope.OrganizationID, q.Scope.ExperimentID, q.Agent, q.Action, raw).Scan(&saved); e != nil {
			return dbError(e)
		}
		if !bytes.Equal(saved, raw) {
			return core.ErrConflict
		}
		return settleEffect(ctx, tx, q.Scope, q.Key, v, core.Succeeded, r.Usage)
	})
}

// claimGateway is the commit just before the one request of a call. One worker wins it. If the time limit of the call is
// over by then, no request can leave any more, so the call ends here at no cost.
func (s *Store) claimGateway(ctx context.Context, a execution.Activation, p program.Action, cfg runtimewire.GatewayConfig, q runtimewire.GatewayRequest) (won bool, result []byte, e error) {
	state := "dispatched"
	if cfg.DeadlineSeconds > 0 && !time.Now().Before(*q.Deadline) {
		state = "result"
		result, _ = json.Marshal(runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest, Response: neverSent, ResponseDigest: program.Digest(neverSent)})
	}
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
		tag, e := tx.Exec(ctx, `UPDATE gateway_attempts SET state=$5,result=$6 WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4 AND state='reserved'`, a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, p.ID, state, result)
		if e != nil {
			return e
		}
		if won = tag.RowsAffected() == 1; !won {
			result = nil
			return nil
		}
		if _, e = tx.Exec(ctx, `UPDATE effects SET state='dispatched' WHERE org=$1 AND run=$2 AND operation=$3 AND state='reserved'`, a.Scope.OrganizationID, a.Scope.ExperimentID, q.Key); e != nil || result == nil {
			return e
		}
		v, e := effectRow(tx.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", a.Scope.OrganizationID, a.Scope.ExperimentID, q.Key))
		if e != nil {
			return e
		}
		return settleEffect(ctx, tx, a.Scope, q.Key, v, core.Succeeded, core.Budget{})
	})
	return won, result, e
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

// releaseUnsent ends each gateway call of a cancelled run that a crash left before its request, at no cost. A request needs
// the step from reserved to dispatched, and a model call also needs its ledger row. A cancelled run refuses these two
// writes. A restored database can have lost them, so a call with no authority stays held. It also ends each pending
// action of an agent whose activation did not end: the activation is blocked, and no worker ends the action after the
// cancel. The caller refuses the close of a run with no cancel, with a worker or with a call that has no known end, and that
// also undoes these changes.
func (s *Store) releaseUnsent(ctx context.Context, tx pgx.Tx, k core.Scope, x *core.Experiment) error {
	rows, e := tx.Query(ctx, `SELECT g.request,g.state='reserved',COALESCE((SELECT t.configuration FROM execution_gateway_targets t WHERE t.target=convert_from(g.request,'UTF8')::jsonb->'Proposal'->>'target_id'),'{}') FROM gateway_attempts g WHERE g.org=$1 AND g.run=$2 AND (g.state='reserved' OR g.state='dispatched' AND NOT EXISTS(SELECT 1 FROM model_operations o WHERE o.org=g.org AND o.run=g.run AND o.operation='gateway-'||g.action))`, k.OrganizationID, k.ExperimentID)
	if e != nil {
		return e
	}
	type attempt struct {
		Request       []byte
		Reserved      bool
		Configuration []byte
	}
	attempts, e := pgx.CollectRows(rows, pgx.RowToStructByPos[attempt])
	if e != nil {
		return e
	}
	for _, a := range attempts {
		var q runtimewire.GatewayRequest
		var cfg runtimewire.GatewayConfig
		if json.Unmarshal(a.Request, &q) != nil || json.Unmarshal(a.Configuration, &cfg) != nil {
			return core.ErrInvalid
		}
		if !a.Reserved && cfg.ConfigurationDigest == "" {
			continue // A tool has no ledger, so nobody knows if the request left.
		}
		if e = s.actionAuthority(ctx, tx, k, q.Agent, q.Action); errors.Is(e, core.ErrDenied) {
			continue
		} else if e != nil {
			return e
		}
		v, e := effectRow(tx.QueryRow(ctx, "SELECT "+effectFields+" FROM effects WHERE org=$1 AND run=$2 AND operation=$3", k.OrganizationID, k.ExperimentID, q.Key))
		if e != nil {
			return e
		}
		if e = releaseEffect(ctx, tx, k, q.Key, v); e != nil {
			return e
		}
		x.Reserved.Tokens -= v.Request.Maximum.Tokens
		x.Reserved.Micros -= v.Request.Maximum.Micros
		result, _ := json.Marshal(integration.Terminal(q, "", "rejected", "cancelled", "", integration.Usage{}).Result)
		if _, e = tx.Exec(ctx, `UPDATE gateway_attempts SET state='result',result=$5 WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, k.OrganizationID, k.ExperimentID, q.Agent, q.Action, result); e != nil {
			return e
		}
	}
	_, e = tx.Exec(ctx, `UPDATE proposed_actions p SET state='fenced',reason='cancelled' FROM agent_states a WHERE p.org=$1 AND p.run=$2 AND p.state='pending' AND a.org=p.org AND a.run=p.run AND a.agent=p.agent AND a.active_generation IS NOT NULL`, k.OrganizationID, k.ExperimentID)
	return e
}
