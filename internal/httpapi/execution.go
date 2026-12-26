package httpapi

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http"
	"strconv"
	"strings"
)

func (h *handler) execution(w http.ResponseWriter, r *http.Request, k core.Scope, parts []string) bool {
	if len(parts) < 4 || (parts[3] != "agents" && parts[3] != "artifacts" && parts[3] != "execution-limits" && parts[3] != "execution-pools") {
		return false
	}
	if h.attemptInspection(w, r, k, parts) {
		return true
	}
	s, ok := h.store.(execution.PublicStore)
	if !ok {
		fail(w, errors.New("execution unavailable"))
		return true
	}
	if len(parts) >= 5 && !pathID(parts[4]) {
		fail(w, core.ErrInvalid)
		return true
	}
	if len(parts) == 4 && parts[3] == "agents" && r.Method == "GET" {
		q, e := page(r)
		if e != nil {
			fail(w, e)
			return true
		}
		catalog, ok := h.store.(interface {
			Agents(context.Context, core.Scope, core.PageRequest) (execution.AgentPage, error)
		})
		if !ok {
			fail(w, errors.New("execution unavailable"))
			return true
		}
		out, e := catalog.Agents(r.Context(), k, q)
		respond(w, 200, out, e)
		return true
	}
	if len(parts) == 4 && parts[3] == "agents" && r.Method == "POST" {
		var body execution.Registration
		e := decode(w, r, &body)
		if e != nil {
			fail(w, e)
			return true
		}
		out, e := s.RegisterAgent(r.Context(), k, body)
		respond(w, 202, out, e)
		return true
	}
	if len(parts) == 6 && parts[3] == "agents" && parts[5] == "events" && r.Method == "POST" {
		var body execution.Submission
		e := decode(w, r, &body)
		if e != nil {
			fail(w, e)
			return true
		}
		out, e := s.AppendEvent(r.Context(), k, parts[4], body)
		respond(w, 202, out, e)
		return true
	}
	if len(parts) == 6 && parts[3] == "agents" && parts[5] == "retry" && r.Method == "POST" {
		var body execution.Retry
		e := decode(w, r, &body)
		if e != nil {
			fail(w, e)
			return true
		}
		// The automatic retry lane owns the identifier form auto-retry-<generation>. A client retry with it
		// would make the retry of the lane a conflict.
		if strings.HasPrefix(body.OperationID, "auto-retry-") || strings.HasPrefix(body.IdempotencyKey, "auto-retry-") {
			write(w, 400, map[string]any{"error": map[string]string{"code": "invalid", "message": "operation_id and idempotency_key must not start with auto-retry-"}})
			return true
		}
		store, ok := h.store.(interface {
			RetryAgent(context.Context, core.Scope, string, execution.Retry) (execution.Receipt, error)
		})
		if !ok {
			fail(w, core.ErrInvalid)
			return true
		}
		out, e := store.RetryAgent(r.Context(), k, parts[4], body)
		respond(w, 202, out, e)
		return true
	}
	if r.Method != "GET" {
		fail(w, core.ErrNotFound)
		return true
	}
	if len(parts) == 6 && parts[3] == "agents" && (parts[5] == "decisions" || parts[5] == "actions") {
		h.journal(w, r, k, parts, s)
		return true
	}
	if r.URL.RawQuery != "" {
		fail(w, core.ErrInvalid)
		return true
	}
	if len(parts) == 7 && parts[3] == "agents" && (parts[5] == "decisions" || parts[5] == "actions") {
		if !pathID(parts[6]) {
			fail(w, core.ErrInvalid)
			return true
		}
		if parts[5] == "decisions" {
			out, e := s.Decision(r.Context(), k, parts[4], parts[6])
			if e != nil {
				fail(w, e)
			} else {
				write(w, 200, publicDecision(out))
			}
		} else {
			out, e := s.Action(r.Context(), k, parts[4], parts[6])
			if e != nil {
				fail(w, e)
			} else {
				view := publicAction(out).(map[string]any)
				if metadata, ok := h.store.(interface {
					ArtifactPublicationMetadata(context.Context, core.Scope, string, string) (map[string]any, error)
				}); ok {
					m, err := metadata.ArtifactPublicationMetadata(r.Context(), k, parts[4], parts[6])
					if err != nil {
						fail(w, err)
						return true
					}
					view["artifact_publication"] = m
					if m != nil && m["state"] != "published" {
						if proposal, ok := view["proposal"].(map[string]any); ok {
							delete(proposal, "content")
						}
					}
				}
				write(w, 200, view)
			}
		}
		return true
	}
	if len(parts) == 5 && parts[3] == "agents" {
		out, e := s.Agent(r.Context(), k, parts[4])
		respond(w, 200, out, e)
		return true
	}
	if len(parts) == 5 && parts[3] == "artifacts" {
		w.Header().Set("Content-Disposition", "attachment")
		out, e := s.Artifact(r.Context(), k, parts[4])
		respond(w, 200, out, e)
		return true
	}
	if len(parts) == 4 && parts[3] == "execution-pools" {
		catalog, ok := h.store.(interface {
			ExecutionPools(context.Context, core.Scope) ([]runtimewire.Pool, error)
		})
		if !ok {
			fail(w, core.ErrDenied)
			return true
		}
		pools, e := catalog.ExecutionPools(r.Context(), k)
		if e != nil {
			fail(w, e)
		} else {
			items := []map[string]any{}
			for _, p := range pools {
				items = append(items, publicPool(p))
			}
			write(w, 200, map[string]any{"pools": items})
		}
		return true
	}
	if len(parts) == 4 && parts[3] == "execution-limits" {
		if store, ok := h.store.(interface {
			Policy(context.Context, core.Scope) (core.Policy, error)
		}); ok {
			p, e := store.Policy(r.Context(), k)
			if e != nil {
				fail(w, e)
			} else {
				// Live caps can lie below existing usage/admitted grants. Only
				// the immutable creation ceiling bounds total run exposure.
				write(w, 200, map[string]any{"limits": p.Limits, "ceiling": p.Ceiling, "policy_revision": p.Revision, "maximum_run_steps": p.Ceiling.Agents * p.Ceiling.Steps, "maximum_run_artifact_bytes": p.Ceiling.Agents * p.Ceiling.ArtifactBytes})
			}
			return true
		}
	}
	fail(w, core.ErrNotFound)
	return true
}

func (h *handler) journal(w http.ResponseWriter, r *http.Request, k core.Scope, parts []string, s execution.PublicStore) {
	q, cursor, meta, e := journalPage(r)
	if e != nil {
		fail(w, e)
		return
	}
	if meta {
		h.journalMetadata(w, r, k, parts, cursor, q.Limit)
		return
	}
	items := make([]map[string]any, 0, q.Limit)
	var next string
	if parts[5] == "decisions" {
		out, err := s.Decisions(r.Context(), k, parts[4], cursor, q.Limit)
		if err != nil {
			fail(w, err)
			return
		}
		for _, d := range out {
			items = append(items, map[string]any{"decision_id": d.ID, "cursor": d.Cursor, "state_version": d.Input.StateVersion + 1, "policy_revision": d.Input.PolicyRevision, "action_count": len(d.Output.Actions)})
			cursor = d.Cursor
		}
	} else {
		out, err := s.Actions(r.Context(), k, parts[4], cursor, q.Limit)
		if err != nil {
			fail(w, err)
			return
		}
		for _, a := range out {
			items = append(items, map[string]any{"sequence": a.Sequence, "action_id": a.ID, "decision_id": a.DecisionID, "status": a.Status, "reason": a.Reason, "kind": a.Proposal.Kind, "recipient": a.Proposal.Recipient, "artifact": publicArtifact(a.Proposal.Artifact)})
			cursor = a.Sequence
		}
	}
	if len(items) > 0 {
		next = strconv.FormatUint(cursor+1, 10)
	}
	write(w, 200, map[string]any{parts[5]: items, "next_cursor": next})
}
