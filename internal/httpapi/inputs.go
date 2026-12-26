package httpapi

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"net/http"
)

func (h *handler) inputs(w http.ResponseWriter, r *http.Request, k core.Scope, p Principal, parts []string) bool {
	if len(parts) == 4 && parts[3] == "artifact-read-grants" && r.Method == "POST" {
		var q execution.ReadGrant
		e := decode(w, r, &q)
		var out execution.GrantAcceptance
		if e == nil {
			s, ok := h.store.(interface {
				GrantArtifactRead(context.Context, core.Scope, string, execution.ReadGrant) (execution.GrantAcceptance, error)
			})
			if !ok {
				e = core.ErrInvalid
			} else {
				out, e = s.GrantArtifactRead(r.Context(), k, p.Subject, q)
			}
		}
		respond(w, 202, out, e)
		return true
	}
	upload := len(parts) == 4 && parts[3] == "artifacts" && r.Method == "POST"
	poll := len(parts) == 5 && parts[3] == "input-ingests" && r.Method == "GET"
	if !upload && !poll {
		return false
	}
	s, ok := h.store.(interface {
		IngestInput(context.Context, core.Scope, string, execution.InputIngest) (execution.InputStatus, error)
		InputIngestStatus(context.Context, core.Scope, string) (execution.InputStatus, error)
	})
	if !ok {
		fail(w, core.ErrInvalid)
		return true
	}
	var out execution.InputStatus
	var e error
	if upload {
		var q execution.InputIngest
		if e = decode(w, r, &q); e == nil {
			out, e = s.IngestInput(r.Context(), k, p.Subject, q)
		}
	} else if !pathID(parts[4]) || r.URL.RawQuery != "" {
		e = core.ErrInvalid
	} else {
		out, e = s.InputIngestStatus(r.Context(), k, parts[4])
	}
	if e != nil {
		fail(w, e)
	} else if upload {
		write(w, 202, out)
	} else {
		write(w, 200, out)
	}
	return true
}
