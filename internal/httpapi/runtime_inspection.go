package httpapi

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"net/http"
)

func (h *handler) attemptInspection(w http.ResponseWriter, r *http.Request, k core.Scope, parts []string) bool {
	if len(parts) < 6 || parts[3] != "agents" || (parts[5] != "runtime-attempts" && parts[5] != "gateway-attempts") {
		return false
	}
	if r.Method != "GET" || len(parts) > 7 {
		fail(w, core.ErrInvalid)
		return true
	}
	q, e := page(r)
	if e != nil {
		fail(w, e)
		return true
	}
	id := ""
	if len(parts) == 7 {
		id = parts[6]
		if !pathID(id) || r.URL.RawQuery != "" {
			fail(w, core.ErrInvalid)
			return true
		}
	}
	s, ok := h.store.(interface {
		AttemptMetadata(context.Context, core.Scope, string, string, string, int, string) ([]map[string]any, error)
	})
	if !ok {
		fail(w, core.ErrDenied)
		return true
	}
	kind := "runtime"
	if parts[5] == "gateway-attempts" {
		kind = "gateway"
	}
	out, e := s.AttemptMetadata(r.Context(), k, parts[4], kind, id, q.Limit, q.Cursor)
	if e != nil {
		fail(w, e)
		return true
	}
	if id != "" {
		write(w, 200, out[0])
		return true
	}
	next := ""
	if len(out) > 0 {
		next, _ = out[len(out)-1]["id"].(string)
	}
	write(w, 200, map[string]any{"attempts": out, "next_cursor": next})
	return true
}
