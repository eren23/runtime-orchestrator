package httpapi

import (
	"github.com/eren23/runtime-orchestrator/internal/core"
	"net/http"
	"strings"
)

func (h *handler) platform(w http.ResponseWriter, r *http.Request, p Principal) {
	if !id(p.Subject) || !p.PlatformOperator {
		fail(w, core.ErrDenied)
		return
	}
	gate := h.commands
	if r.Method == "GET" {
		gate = h.inspections
	}
	release, ok := gate.Try("platform:" + p.Subject)
	if !ok {
		w.Header().Set("Retry-After", "1")
		write(w, 429, map[string]any{"error": map[string]string{"code": "admission_overloaded"}})
		return
	}
	defer release()
	store := h.store
	if r.Method == "GET" && h.inspection != nil {
		store = h.inspection
	}
	if strings.HasPrefix(r.URL.Path, "/v1/platform/recovery") {
		h.recoveryControl(w, r, p, store)
		return
	}
	fail(w, core.ErrNotFound)
}
