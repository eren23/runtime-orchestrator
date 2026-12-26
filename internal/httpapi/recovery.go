package httpapi

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"net/http"
)

func (h *handler) recoveryControl(w http.ResponseWriter, r *http.Request, p Principal, store core.Store) {
	api, ok := store.(interface {
		RecoveryState(context.Context) (recovery.State, error)
		ChangeRecovery(context.Context, string, recovery.Command) (recovery.Receipt, error)
	})
	if !ok {
		fail(w, core.ErrDenied)
		return
	}
	if r.URL.RawQuery != "" {
		fail(w, core.ErrInvalid)
		return
	}
	if r.URL.Path == "/v1/platform/recovery" && r.Method == "GET" {
		v, e := api.RecoveryState(r.Context())
		if e != nil {
			fail(w, e)
			return
		}
		write(w, 200, v)
		return
	}
	if r.URL.Path != "/v1/platform/recovery/commands" || r.Method != "POST" {
		fail(w, core.ErrNotFound)
		return
	}
	var c recovery.Command
	if e := decode(w, r, &c); e != nil {
		fail(w, e)
		return
	}
	v, e := api.ChangeRecovery(r.Context(), p.Subject, c)
	if e != nil {
		fail(w, e)
		return
	}
	write(w, 202, v)
}
