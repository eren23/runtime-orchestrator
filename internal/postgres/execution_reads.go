package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"strings"
	"time"
)

type agentState string

const (
	agentActive   agentState = "active"
	agentFinished agentState = "finished"
	agentBlocked  agentState = "blocked"
	agentHeld     agentState = "held"
)

func (s *Store) Agent(ctx context.Context, k core.Scope, id string) (execution.Agent, error) {
	if e := s.contentGuard(ctx, k); e != nil {
		return execution.Agent{}, e
	}
	var a execution.Agent
	var lb, pb []byte
	var used int64
	if !validScope(k) || !program.SafeID(id) {
		return a, core.ErrInvalid
	}
	e := s.pool.QueryRow(ctx, `SELECT a.agent,a.program_digest,a.program_version,a.state,a.state_version,a.consumed_cursor,a.next_sequence,COALESCE(a.active_generation,0),a.status,a.reason,a.cell_id,a.routing_generation,e.execution_created_at,e.execution_limits,e.revision,e.paused,a.observed_revision,a.action_policy,a.artifact_bytes FROM agent_states a JOIN experiments e ON e.org=a.org AND e.id=a.run WHERE a.org=$1 AND a.run=$2 AND a.agent=$3`, k.OrganizationID, k.ExperimentID, id).Scan(&a.ID, &a.ProgramDigest, &a.ProgramVersion, &a.State, &a.StateVersion, &a.Cursor, &a.NextSequence, &a.ActiveGeneration, &a.Status, &a.Reason, &a.CellID, &a.RoutingGeneration, &a.Deadline, &lb, &a.PolicyRevision, &a.Paused, &a.ObservedRevision, &pb, &used)
	if e != nil {
		return a, dbError(e)
	}
	if e = s.checkRetainedContent(ctx, k, 10, []string{id}); e != nil {
		return execution.Agent{}, e
	}
	l := execution.DefaultLimits()
	if lb != nil {
		if e = json.Unmarshal(lb, &l); e != nil {
			return a, e
		}
	}
	if e = json.Unmarshal(pb, &a.Policy); e != nil {
		return a, e
	}
	a.RemainingSteps = max(0, l.Steps-int64(a.Cursor))
	a.RemainingArtifactBytes = max(0, l.ArtifactBytes-used)
	if a.Paused && a.Cursor < a.NextSequence && agentState(a.Status) != agentBlocked && agentState(a.Status) != agentFinished {
		a.Status = string(agentHeld)
	}
	a.Deadline = a.Deadline.Add(time.Duration(l.DurationSeconds) * time.Second)
	return a, nil
}
func (s *Store) Decisions(ctx context.Context, k core.Scope, agent string, after uint64, limit int) ([]execution.Decision, error) {
	if e := s.contentGuard(ctx, k); e != nil {
		return nil, e
	}
	if limit < 1 || limit > 100 || after > 1<<63-1 {
		return nil, core.ErrInvalid
	}
	if _, e := s.Agent(ctx, k, agent); e != nil {
		return nil, e
	}
	rows, e := s.pool.Query(ctx, `SELECT decision,cursor,input,output FROM agent_decisions WHERE org=$1 AND run=$2 AND agent=$3 AND cursor>=$4 ORDER BY cursor LIMIT $5`, k.OrganizationID, k.ExperimentID, agent, after, limit)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []execution.Decision{}
	used := 0
	for rows.Next() {
		var d execution.Decision
		var ib, ob []byte
		if e = rows.Scan(&d.ID, &d.Cursor, &ib, &ob); e != nil {
			return nil, e
		}
		if used+len(ib)+len(ob)+256 > 512*1024 {
			break
		}
		used += len(ib) + len(ob) + 256
		if d.Input, _, e = decodeDecisionInput(ib); e != nil {
			rows.Close()
			return nil, s.contentFailure(ctx, k, "corrupt")
		}
		if d.Output, _, e = decodeDecisionOutput(ob); e != nil {
			rows.Close()
			return nil, s.contentFailure(ctx, k, "corrupt")
		}
		out = append(out, d)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return nil, e
	}
	for i := range out {
		if e = s.redactPendingArtifacts(ctx, k, agent, out[i].Output.Actions); e != nil {
			return nil, e
		}
	}
	if e = s.contentGuard(ctx, k); e != nil {
		return nil, e
	}
	return out, nil
}
func (s *Store) Actions(ctx context.Context, k core.Scope, agent string, after uint64, limit int) ([]execution.Action, error) {
	if e := s.contentGuard(ctx, k); e != nil {
		return nil, e
	}
	if limit < 1 || limit > 100 || after > 1<<63-1 {
		return nil, core.ErrInvalid
	}
	if _, e := s.Agent(ctx, k, agent); e != nil {
		return nil, e
	}
	rows, e := s.pool.Query(ctx, `SELECT d.cursor*32+a.action_index,a.action,a.decision,a.state,a.reason,a.payload FROM proposed_actions a JOIN agent_decisions d ON d.org=a.org AND d.run=a.run AND d.agent=a.agent AND d.decision=a.decision WHERE a.org=$1 AND a.run=$2 AND a.agent=$3 AND d.cursor*32+a.action_index>=$4 ORDER BY d.cursor,a.action_index LIMIT $5`, k.OrganizationID, k.ExperimentID, agent, after, limit)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	out := []execution.Action{}
	used := 0
	for rows.Next() {
		var a execution.Action
		var b []byte
		if e = rows.Scan(&a.Sequence, &a.ID, &a.DecisionID, &a.Status, &a.Reason, &b); e != nil {
			return nil, e
		}
		if used+len(b)+512 > 512*1024 {
			break
		}
		used += len(b) + 512
		if a.Proposal, e = decodeAction(b); e != nil {
			rows.Close()
			return nil, s.contentFailure(ctx, k, "corrupt")
		}
		out = append(out, a)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return nil, e
	}
	for i := range out {
		actions := []program.Action{out[i].Proposal}
		if e = s.redactPendingArtifacts(ctx, k, agent, actions); e != nil {
			return nil, e
		}
		out[i].Proposal = actions[0]
	}
	if e = s.contentGuard(ctx, k); e != nil {
		return nil, e
	}
	return out, nil
}
func (s *Store) Artifact(ctx context.Context, k core.Scope, id string) (execution.Artifact, error) {
	if e := s.contentGuard(ctx, k); e != nil {
		return execution.Artifact{}, e
	}
	var a execution.Artifact
	var key string
	if !validScope(k) || !program.SafeID(id) {
		return a, core.ErrInvalid
	}
	if strings.HasPrefix(id, execution.InputPrefix) {
		return s.inputArtifact(ctx, k, id)
	}
	e := s.pool.QueryRow(ctx, `SELECT artifact,agent,action,digest,size,media_type,content,object_key FROM execution_artifacts WHERE org=$1 AND run=$2 AND artifact=$3`, k.OrganizationID, k.ExperimentID, id).Scan(&a.ID, &a.AgentID, &a.ActionID, &a.Digest, &a.Size, &a.MediaType, &a.Content, &key)
	if e != nil {
		return a, dbError(e)
	}
	if e = s.checkRetainedContent(ctx, k, 0, []string{id}); e != nil {
		return execution.Artifact{}, e
	}
	// A legacy row of the removed S3 store has its bytes outside PostgreSQL.
	if key != "" {
		return execution.Artifact{}, s.contentFailure(ctx, k, "unavailable")
	}
	if a.Size != int64(len(a.Content)) || a.Digest != program.Digest(a.Content) {
		return execution.Artifact{}, s.contentFailure(ctx, k, "unavailable")
	}
	if e = s.contentGuard(ctx, k); e != nil {
		return execution.Artifact{}, e
	}
	return a, nil
}

func (s *Store) ExecutionLimits(ctx context.Context, k core.Scope) (execution.Limits, error) {
	var raw []byte
	l := execution.DefaultLimits()
	if !validScope(k) {
		return l, core.ErrInvalid
	}
	e := s.pool.QueryRow(ctx, `SELECT execution_limits FROM experiments WHERE org=$1 AND id=$2`, k.OrganizationID, k.ExperimentID).Scan(&raw)
	if e != nil {
		return l, dbError(e)
	}
	if raw != nil {
		e = json.Unmarshal(raw, &l)
	}
	return l, e
}

func (s *Store) Decision(ctx context.Context, k core.Scope, agent, id string) (execution.Decision, error) {
	if e := s.contentGuard(ctx, k); e != nil {
		return execution.Decision{}, e
	}
	var d execution.Decision
	var ib, ob []byte
	if !validScope(k) || !program.SafeID(agent) || !program.SafeID(id) {
		return d, core.ErrInvalid
	}
	e := s.pool.QueryRow(ctx, `SELECT decision,cursor,input,output FROM agent_decisions WHERE org=$1 AND run=$2 AND agent=$3 AND decision=$4`, k.OrganizationID, k.ExperimentID, agent, id).Scan(&d.ID, &d.Cursor, &ib, &ob)
	if e != nil {
		return d, dbError(e)
	}
	if e = s.checkRetainedContent(ctx, k, 2, []string{agent, id}); e != nil {
		return execution.Decision{}, e
	}
	if d.Input, _, e = decodeDecisionInput(ib); e != nil {
		return execution.Decision{}, s.contentFailure(ctx, k, "corrupt")
	}
	d.Output, _, e = decodeDecisionOutput(ob)
	if e != nil {
		return execution.Decision{}, s.contentFailure(ctx, k, "corrupt")
	}
	if e == nil {
		e = s.redactPendingArtifacts(ctx, k, agent, d.Output.Actions)
	}
	return d, e
}
func (s *Store) Action(ctx context.Context, k core.Scope, agent, id string) (execution.Action, error) {
	if e := s.contentGuard(ctx, k); e != nil {
		return execution.Action{}, e
	}
	var a execution.Action
	var b []byte
	if !validScope(k) || !program.SafeID(agent) || !program.SafeID(id) {
		return a, core.ErrInvalid
	}
	e := s.pool.QueryRow(ctx, `SELECT d.cursor*32+a.action_index,a.action,a.decision,a.state,a.reason,a.payload FROM proposed_actions a JOIN agent_decisions d ON d.org=a.org AND d.run=a.run AND d.agent=a.agent AND d.decision=a.decision WHERE a.org=$1 AND a.run=$2 AND a.agent=$3 AND a.action=$4`, k.OrganizationID, k.ExperimentID, agent, id).Scan(&a.Sequence, &a.ID, &a.DecisionID, &a.Status, &a.Reason, &b)
	if e != nil {
		return a, dbError(e)
	}
	if e = s.checkRetainedContent(ctx, k, 1, []string{agent, id}); e != nil {
		return execution.Action{}, e
	}
	a.Proposal, e = decodeAction(b)
	if e != nil {
		return execution.Action{}, s.contentFailure(ctx, k, "corrupt")
	}
	if e == nil {
		actions := []program.Action{a.Proposal}
		e = s.redactPendingArtifacts(ctx, k, agent, actions)
		a.Proposal = actions[0]
	}
	return a, e
}

// Pending S3 content is private even through decision/action detail. SQL journal
// bytes remain immutable; this changes only the authenticated read projection.
func (s *Store) redactPendingArtifacts(ctx context.Context, k core.Scope, agent string, actions []program.Action) error {
	for i := range actions {
		p := &actions[i]
		if p.Kind != "artifact" {
			continue
		}
		var pending bool
		if e := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM artifact_publications WHERE org=$1 AND run=$2 AND agent=$3 AND action=$4 AND state!='published')`, k.OrganizationID, k.ExperimentID, agent, p.ID).Scan(&pending); e != nil {
			return e
		}
		if pending {
			p.Content = nil
		}
	}
	return nil
}
