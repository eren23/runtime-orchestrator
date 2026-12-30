package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
)

// Page-bounded joins and source hashes retain sealed integrity without moving
// journal payloads to the API or one integrity/schedule query per result.
func (s *Store) attemptInspectionBatch(ctx context.Context, k core.Scope, agent, kind string, index int, ids []string) (map[string]map[string]any, error) {
	out := map[string]map[string]any{}
	if len(ids) == 0 {
		return out, nil
	}
	table, key, effect := "runtime_attempts", "decision", "a.attempt"
	if kind == "gateway" {
		table, key, effect = "gateway_attempts", "action", "'gateway-'||a.action"
	}
	query := `SELECT a.` + key + `,x.retention_phase,m.digest,CASE WHEN x.retention_phase='closed' THEN encode(sha256(convert_to(row_to_json(a)::text,'UTF8')),'hex') ELSE '' END,
 CASE WHEN x.retention_phase='closed' THEN em.digest=encode(sha256(convert_to(row_to_json(e)::text,'UTF8')),'hex') ELSE true END,
 jsonb_build_object('recovery_held',ra.held,'recovery_epoch',ra.epoch,'recovery_generation',ra.generation,'observed_at',clock_timestamp(),'wait_reason',CASE WHEN x.retention_phase!='open' THEN 'sealed_recovery_unsupported' WHEN ra.held THEN 'recovery_hold' ELSE '' END,'next_action','original_lookup_only','freshness','database_observation_only')
 FROM ` + table + ` a JOIN experiments x ON x.org=a.org AND x.id=a.run JOIN recovery_authority ra ON ra.singleton
 JOIN effects e ON e.org=a.org AND e.run=a.run AND e.operation=` + effect + `
 LEFT JOIN retention_manifest m ON m.org=a.org AND m.run=a.run AND m.table_index=$5 AND m.row_key=ARRAY[a.agent,a.` + key + `]
 LEFT JOIN retention_manifest em ON em.org=e.org AND em.run=e.run AND em.table_index=14 AND em.row_key=ARRAY[e.operation]
 WHERE a.org=$1 AND a.run=$2 AND a.agent=$3 AND a.` + key + `=ANY($4)`
	rows, e := s.pool.Query(ctx, query, k.OrganizationID, k.ExperimentID, agent, ids, index)
	if e != nil {
		return nil, e
	}
	corrupt := false
	expired := false
	for rows.Next() {
		var id, phase, hash string
		var manifest *string
		var effectOK *bool
		var raw []byte
		if e = rows.Scan(&id, &phase, &manifest, &hash, &effectOK, &raw); e != nil {
			rows.Close()
			return nil, e
		}
		expired = expired || phase == "expiring" || phase == "retired"
		corrupt = corrupt || phase == "closed" && (manifest == nil || *manifest != hash || effectOK == nil || !*effectOK)
		var v map[string]any
		if e = json.Unmarshal(raw, &v); e != nil {
			rows.Close()
			return nil, e
		}
		out[id] = v
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return nil, e
	}
	if expired {
		return nil, core.ErrExpired
	}
	if len(out) != len(ids) {
		return nil, s.contentFailure(ctx, k, "missing")
	}
	if corrupt {
		return nil, s.contentFailure(ctx, k, "corrupt")
	}
	if kind != "runtime" {
		return out, s.gatewayInspectionBatch(ctx, k, agent, ids, out)
	}
	rows, e = s.pool.Query(ctx, `SELECT a.decision,jsonb_build_object(
 'cleanup_attempts',COALESCE(q.attempts,0),'manual_allowance',COALESCE(q.manual_allowance,0),'cleanup_attempts_exhausted',COALESCE(q.attempts>=16+q.manual_allowance,false),'retry_at',q.next_at,
 'physical_state',CASE WHEN a.released THEN 'released' ELSE 'held' END,
 'provider_identity',CASE WHEN a.object IS NOT NULL THEN jsonb_build_object('organization_id',a.org,'run_id',a.run,'agent_id',a.agent,'attempt_id',a.attempt,'uid',convert_from(a.object,'UTF8')::jsonb->'Binding'->'UID','physical_uid',convert_from(a.object,'UTF8')::jsonb->'Binding'->'PhysicalUID','incarnation',convert_from(a.object,'UTF8')::jsonb->'Binding'->'Incarnation') ELSE NULL END,
 'next_action',CASE WHEN x.retention_phase!='open' THEN 'held_sealed_unsupported' WHEN a.cleanup='confirmed' THEN 'none' WHEN q.attempts>=16+q.manual_allowance THEN CASE WHEN q.manual_allowance>=16 THEN 'held_manual_budget_exhausted' ELSE 'operator_rearm_original_cleanup' END ELSE 'reconcile_original_cleanup' END)
 FROM runtime_attempts a JOIN experiments x ON x.org=a.org AND x.id=a.run
 LEFT JOIN runtime_cleanup_schedule q ON q.org=a.org AND q.run=a.run AND q.agent=a.agent AND q.decision=a.decision
 WHERE a.org=$1 AND a.run=$2 AND a.agent=$3 AND a.decision=ANY($4)`, k.OrganizationID, k.ExperimentID, agent, ids)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var raw []byte
		if e = rows.Scan(&id, &raw); e != nil {
			return nil, e
		}
		var extra map[string]any
		if e = json.Unmarshal(raw, &extra); e != nil {
			return nil, e
		}
		for key, value := range extra {
			out[id][key] = value
		}
	}
	return out, rows.Err()
}

// Model accounting joins are bounded by this gateway page. A known response ID
// is an original lookup capability, never evidence of Count/invoice finality.
func (s *Store) gatewayInspectionBatch(ctx context.Context, k core.Scope, agent string, ids []string, out map[string]map[string]any) error {
	rows, e := s.pool.Query(ctx, `SELECT a.action,CASE WHEN x.retention_phase='closed' AND o.operation IS NOT NULL THEN m.digest=encode(sha256(convert_to(row_to_json(o)::text,'UTF8')),'hex') ELSE true END,
 jsonb_build_object('provider_id',o.provider_id,'accounting_state',o.state,'accounting_attempts',COALESCE(q.attempts,0),'manual_allowance',COALESCE(q.manual_allowance,0),'accounting_attempts_exhausted',COALESCE(q.attempts>=16+q.manual_allowance,false),'retry_at',q.next_at,
 'next_action',CASE WHEN x.retention_phase!='open' THEN 'held_sealed_unsupported' WHEN o.state='terminal' OR a.state='result' THEN 'none' WHEN o.operation IS NULL THEN CASE WHEN a.state='dispatched' AND NOT COALESCE(convert_from(t.configuration,'UTF8')::jsonb ? 'ConfigurationDigest',true) AND (convert_from(a.request,'UTF8')::jsonb->>'Deadline')::timestamptz<=clock_timestamp()-interval '10 seconds' THEN 'operator_settle_reserved_maximum' ELSE 'original_lookup_only' END WHEN o.provider_id='' THEN CASE WHEN o.state='dispatched' AND q.attempts>=16+q.manual_allowance THEN 'operator_settle_reserved_maximum' ELSE 'held_missing_provider_id' END WHEN q.attempts>=16+q.manual_allowance THEN CASE WHEN q.manual_allowance>=16 THEN 'held_manual_budget_exhausted' ELSE 'operator_rearm_original_accounting' END ELSE 'reconcile_original_accounting' END)
 || CASE WHEN convert_from(o.terminal,'UTF8')::jsonb->>'Disposition'='model_reserved_maximum' THEN jsonb_build_object('settlement_kind','model_reserved_maximum') WHEN o.operation IS NULL AND convert_from(a.result,'UTF8')::jsonb->>'ResponseDigest'=$5 THEN jsonb_build_object('settlement_kind','gateway_reserved_maximum') ELSE '{}'::jsonb END
 FROM gateway_attempts a JOIN experiments x ON x.org=a.org AND x.id=a.run
 LEFT JOIN model_operations o ON o.org=a.org AND o.run=a.run AND o.operation='gateway-'||a.action
 LEFT JOIN execution_gateway_targets t ON t.target=convert_from(a.request,'UTF8')::jsonb->'Proposal'->>'target_id'
 LEFT JOIN model_reconcile_schedule q ON q.org=o.org AND q.run=o.run AND q.operation=o.operation
 LEFT JOIN retention_manifest m ON m.org=o.org AND m.run=o.run AND m.table_index=17 AND m.row_key=ARRAY[o.operation]
 WHERE a.org=$1 AND a.run=$2 AND a.agent=$3 AND a.action=ANY($4)`, k.OrganizationID, k.ExperimentID, agent, ids, program.Digest(toolMaximum))
	if e != nil {
		return e
	}
	corrupt := false
	for rows.Next() {
		var id string
		var valid *bool
		var raw []byte
		if e = rows.Scan(&id, &valid, &raw); e != nil {
			rows.Close()
			return e
		}
		corrupt = corrupt || valid == nil || !*valid
		var extra map[string]any
		if e = json.Unmarshal(raw, &extra); e != nil {
			rows.Close()
			return e
		}
		for key, value := range extra {
			out[id][key] = value
		}
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	if corrupt {
		return s.contentFailure(ctx, k, "corrupt")
	}
	return nil
}
