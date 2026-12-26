package httpapi

import (
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"net/http"
	"net/url"
	"strconv"
)

func journalPage(r *http.Request) (core.PageRequest, uint64, bool, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return core.PageRequest{}, 0, false, core.ErrInvalid
	}
	view, meta := values["view"]
	if meta && (len(view) != 1 || view[0] != "metadata") {
		return core.PageRequest{}, 0, false, core.ErrInvalid
	}
	values.Del("view")
	p, err := pageValues(values)
	if err != nil || p.Cursor == "" {
		return p, 0, meta, err
	}
	after, err := strconv.ParseUint(p.Cursor, 10, 63)
	if err != nil {
		return p, 0, meta, core.ErrInvalid
	}
	return p, after, meta, nil
}

func (h *handler) journalMetadata(w http.ResponseWriter, r *http.Request, k core.Scope, parts []string, after uint64, limit int) {
	api, ok := h.store.(interface {
		JournalMetadata(context.Context, core.Scope, string, string, uint64, int) ([]map[string]any, string, error)
	})
	if !ok {
		fail(w, core.ErrDenied)
		return
	}
	items, next, e := api.JournalMetadata(r.Context(), k, parts[4], parts[5], after, limit)
	if e != nil {
		fail(w, e)
		return
	}
	write(w, 200, map[string]any{parts[5]: items, "next_cursor": next})
}
