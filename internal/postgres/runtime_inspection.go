package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
)

func budgetView(b core.Budget) map[string]int64 {
	return map[string]int64{"tokens": b.Tokens, "micros": b.Micros}
}

// AttemptMetadata is a bounded projection, never a transport/result/credential dump.
func (s *Store) AttemptMetadata(ctx context.Context, k core.Scope, agent, kind, id string, limit int, after string) ([]map[string]any, error) {
	if limit < 1 || limit > 100 || (id != "" && !program.SafeID(id)) || (after != "" && !program.SafeID(after)) {
		return nil, core.ErrInvalid
	}
	if _, e := s.Agent(ctx, k, agent); e != nil {
		return nil, e
	}
	index := 8
	query := `SELECT a.decision,a.attempt,a.state,a.reason,a.cleanup,convert_to(jsonb_build_object('Pool',convert_from(a.placement,'UTF8')::jsonb->'Pool')::text,'UTF8'),a.result IS NOT NULL,COALESCE(encode(sha256(a.result),'hex'),''),convert_to(jsonb_build_object('Terminated',convert_from(a.cleanup_receipt,'UTF8')::jsonb->'Terminated','BillingFinal',convert_from(a.cleanup_receipt,'UTF8')::jsonb->'BillingFinal','CleanupComplete',convert_from(a.cleanup_receipt,'UTF8')::jsonb->'CleanupComplete','SettlementKind',convert_from(a.cleanup_receipt,'UTF8')::jsonb->'SettlementKind','SettlementSource',convert_from(a.cleanup_receipt,'UTF8')::jsonb->'SettlementSource')::text,'UTF8'),e.state,e.maximum_tokens,e.maximum_micros,e.actual_tokens,e.actual_micros FROM runtime_attempts a JOIN effects e ON e.org=a.org AND e.run=a.run AND e.operation=a.attempt WHERE a.org=$1 AND a.run=$2 AND a.agent=$3 AND ($4='' OR a.decision=$4) AND a.decision>$5 ORDER BY a.decision LIMIT $6`
	if kind == "gateway" {
		index = 9
		query = `SELECT a.action,'gateway-'||a.action,a.state,p.reason,'not_applicable',convert_to(jsonb_build_object('Proposal',jsonb_build_object('target_id',convert_from(a.request,'UTF8')::jsonb->'Proposal'->'target_id','target_revision',convert_from(a.request,'UTF8')::jsonb->'Proposal'->'target_revision'))::text,'UTF8'),a.result IS NOT NULL,COALESCE(encode(sha256(a.result),'hex'),''),NULL::bytea,e.state,e.maximum_tokens,e.maximum_micros,e.actual_tokens,e.actual_micros FROM gateway_attempts a JOIN effects e ON e.org=a.org AND e.run=a.run AND e.operation='gateway-'||a.action JOIN proposed_actions p ON p.org=a.org AND p.run=a.run AND p.agent=a.agent AND p.action=a.action WHERE a.org=$1 AND a.run=$2 AND a.agent=$3 AND ($4='' OR a.action=$4) AND a.action>$5 ORDER BY a.action LIMIT $6`
	} else if kind != "runtime" {
		return nil, core.ErrInvalid
	}
	rows, e := s.pool.Query(ctx, query, k.OrganizationID, k.ExperimentID, agent, id, after, limit)
	if e != nil {
		return nil, e
	}
	type record struct {
		id, attempt, state, reason, cleanup, effect string
		request, receipt                            []byte
		resultPresent                               bool
		resultDigest                                string
		maximum, actual                             core.Budget
	}
	records := []record{}
	for rows.Next() {
		var r record
		if e = rows.Scan(&r.id, &r.attempt, &r.state, &r.reason, &r.cleanup, &r.request, &r.resultPresent, &r.resultDigest, &r.receipt, &r.effect, &r.maximum.Tokens, &r.maximum.Micros, &r.actual.Tokens, &r.actual.Micros); e != nil {
			rows.Close()
			return nil, e
		}
		records = append(records, r)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return nil, e
	}
	if id != "" && len(records) == 0 {
		return nil, core.ErrNotFound
	}
	ids := make([]string, 0, len(records))
	for _, r := range records {
		ids = append(ids, r.id)
	}
	extras, e := s.attemptInspectionBatch(ctx, k, agent, kind, index, ids)
	if e != nil {
		return nil, e
	}
	out := []map[string]any{}
	for _, r := range records {
		held := core.Budget{}
		if r.effect != "succeeded" && r.effect != "failed" {
			held = r.maximum
		}
		v := map[string]any{"id": r.id, "attempt_id": r.attempt, "state": r.state, "reason": r.reason, "cleanup": r.cleanup, "result_present": r.resultPresent, "result_digest": "", "held_exposure": budgetView(held), "settled_usage": budgetView(r.actual), "settlement_kind": "unknown", "billing_final": false, "termination_confirmed": false}
		if r.resultPresent {
			v["result_digest"] = r.resultDigest
		}
		if kind == "runtime" {
			var p runtimewire.Placement
			var receipt runtimewire.Object
			if json.Unmarshal(r.request, &p) != nil {
				return nil, core.ErrInvalid
			}
			if r.receipt != nil && json.Unmarshal(r.receipt, &receipt) != nil {
				return nil, core.ErrInvalid
			}
			v["decision_id"] = r.id
			v["pool_id"] = p.Pool.ID
			v["profile_revision"] = p.Pool.ProfileRevision
			if receipt.SettlementKind != "" {
				v["settlement_kind"] = receipt.SettlementKind
			} else if receipt.BillingFinal {
				v["settlement_kind"] = "provider_final_usage"
			}
			v["settlement_source"] = receipt.SettlementSource
			v["billing_final"] = receipt.BillingFinal
			v["termination_confirmed"] = receipt.Terminated
			v["cleanup_complete"] = receipt.CleanupComplete

		} else {
			var q runtimewire.GatewayRequest
			if json.Unmarshal(r.request, &q) != nil {
				return nil, core.ErrInvalid
			}
			v["action_id"] = r.id
			v["target_id"] = q.Proposal.Target
			v["target_revision"] = q.Proposal.Revision
			if r.resultPresent {
				v["settlement_kind"] = "gateway_reported_usage"
			}
		}
		for key, value := range extras[r.id] {
			v[key] = value
		}
		out = append(out, v)
	}
	if e = s.contentGuard(ctx, k); e != nil {
		return nil, e
	}
	return out, nil
}
func (s *Store) ArtifactPublicationMetadata(ctx context.Context, k core.Scope, agent, action string) (map[string]any, error) {
	proposal, err := s.Action(ctx, k, agent, action)
	if err != nil {
		return nil, err
	}
	receipt, err := s.publicationReceiptMetadata(ctx, k, agent, proposal)
	if err != nil {
		return nil, err
	}
	var state string
	var held, staged bool
	var attempts int
	e := s.pool.QueryRow(ctx, `SELECT state,held,staged,attempts FROM artifact_publications WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4`, k.OrganizationID, k.ExperimentID, agent, action).Scan(&state, &held, &staged, &attempts)
	if errors.Is(e, pgx.ErrNoRows) {
		if receipt != nil {
			receipt["state"] = "published"
		}
		return receipt, nil
	}
	if e != nil {
		return nil, e
	}
	if e = s.checkRetainedContent(ctx, k, 16, []string{agent, action}); e != nil {
		return nil, e
	}
	view := map[string]any{"state": state, "held": held, "staged": staged, "automatic_attempts": attempts, "attempts_exhausted": attempts >= 16}
	for key, value := range receipt {
		view[key] = value
	}
	return view, nil
}
