package httpapi

import (
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// Explicit HTTP projections leave retained journal and Temporal encodings alone.
func publicArtifact(a *program.Artifact) any {
	if a == nil {
		return nil
	}
	return map[string]any{"artifact_id": a.ID, "sha256": a.Digest, "size": a.Size}
}
func publicProposal(a program.Action) map[string]any {
	return map[string]any{"action_id": a.ID, "kind": a.Kind, "recipient": a.Recipient, "message": a.Message, "artifact": publicArtifact(a.Artifact), "content": a.Content, "media_type": a.MediaType, "gateway": publicGateway(a.Gateway)}
}
func publicAction(a execution.Action) any {
	return map[string]any{"sequence": a.Sequence, "action_id": a.ID, "decision_id": a.DecisionID, "status": a.Status, "reason": a.Reason, "proposal": publicProposal(a.Proposal)}
}
func publicDecision(d execution.Decision) any {
	i := d.Input
	actions := make([]map[string]any, 0, len(d.Output.Actions))
	for _, a := range d.Output.Actions {
		actions = append(actions, publicProposal(a))
	}
	return map[string]any{"decision_id": d.ID, "cursor": d.Cursor, "input": map[string]any{
		"version": i.Version, "agent_id": i.AgentID, "activation_id": i.ActivationID, "activation_generation": i.ActivationGeneration, "decision_id": i.DecisionID, "program_digest": i.ProgramDigest, "program_version": i.ProgramVersion, "state_version": i.StateVersion, "cursor": i.Cursor, "event": map[string]any{"event_id": i.Event.ID, "kind": i.Event.Kind, "data": i.Event.Data}, "state": i.State, "policy_revision": i.PolicyRevision, "cell_id": i.CellID, "routing_generation": i.RoutingGeneration}, "output": map[string]any{"state": d.Output.State, "actions": actions}}
}

func publicBudget(b core.Budget) any { return map[string]int64{"tokens": b.Tokens, "micros": b.Micros} }
func publicGateway(g *program.Gateway) any {
	if g == nil {
		return nil
	}
	return map[string]any{"target_id": g.Target, "target_revision": g.Revision, "arguments": g.Arguments, "maximum_exposure": publicBudget(g.Maximum)}
}
func publicPool(p runtimewire.Pool) map[string]any {
	b, _ := json.Marshal(p)
	var out map[string]any
	json.Unmarshal(b, &out)
	out["maximum_exposure"] = publicBudget(p.Maximum)
	return out
}
