package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type handler struct {
	store                 core.Store
	auth                  Authenticator
	ready                 func(context.Context) error
	inspection            core.Store
	commands, inspections *capacity.Gate
}
type Option func(*handler)

// WithInspectionStore reserves a separate SQL pool for read requests.
func WithInspectionStore(store core.Store) Option { return func(h *handler) { h.inspection = store } }

func WithReadiness(check func(context.Context) error) Option {
	return func(h *handler) { h.ready = check }
}
func NewHandler(store core.Store, auth Authenticator, options ...Option) http.Handler {
	h := &handler{store: store, auth: auth, commands: capacity.NewGate(4, 1), inspections: capacity.NewGate(8, 2)}
	for _, o := range options {
		o(h)
	}
	return h
}

type budget struct {
	Tokens int64 `json:"tokens"`
	Micros int64 `json:"micros"`
}
type experiment struct {
	ID       string `json:"id"`
	Revision uint64 `json:"revision"`
	Fenced   bool   `json:"fenced"`
	Limit    budget `json:"limit"`
	Reserved budget `json:"reserved"`
	Used     budget `json:"used"`
}
type receipt struct {
	OperationID  string            `json:"operation_id"`
	Revision     uint64            `json:"revision"`
	State        core.CommandState `json:"state"`
	PolicyEffect string            `json:"policy_effect"`
}
type eventDTO struct {
	Sequence    uint64 `json:"sequence"`
	Kind        string `json:"kind"`
	OperationID string `json:"operation_id,omitempty"`
}

func exp(x core.Experiment) experiment {
	return experiment{x.Scope.ExperimentID, x.Revision, x.Fenced, budget(x.Limit), budget(x.Reserved), budget(x.Used)}
}
func rec(x core.Receipt) receipt { return receipt{x.OperationID, x.Revision, x.State, x.PolicyEffect} }
func write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
func respond(w http.ResponseWriter, status int, out any, err error) {
	if err != nil {
		fail(w, err)
		return
	}
	write(w, status, out)
}

func fail(w http.ResponseWriter, e error) {
	status, code, message := 503, "unavailable", "service unavailable"
	switch {
	case errors.Is(e, ErrUnauthenticated):
		status, code, message = 401, "unauthenticated", "authentication required"
	case errors.Is(e, core.ErrExpired):
		status, code, message = 410, "content_expired", "retained content expired"
	case errors.Is(e, core.ErrContentUnavailable):
		status, code, message = 409, "content_unavailable", "retained content unavailable"
	case errors.Is(e, core.ErrInvalid):
		status, code, message = 400, "invalid", "invalid request"
	case errors.Is(e, core.ErrDenied):
		status, code, message = 403, "denied", "permission denied"
	case errors.Is(e, core.ErrNotFound):
		status, code, message = 404, "not_found", "not found"
	case errors.Is(e, core.ErrConflict):
		status, code, message = 409, "conflict", "operation conflict"
	case errors.Is(e, core.ErrExhausted):
		status, code, message = 429, "exhausted", "capacity exhausted"
	}
	if status == 401 {
		w.Header().Set("WWW-Authenticate", "Bearer")
	}
	write(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}
func id(s string) bool {
	return len(s) > 0 && len(s) <= 128 && strings.TrimSpace(s) == s && strings.IndexFunc(s, func(r rune) bool { return r < 32 || r == 127 }) < 0
}
func pathID(s string) bool { return id(s) && !strings.ContainsAny(s, `/\`) }
func decode(w http.ResponseWriter, r *http.Request, v any) error {
	limit := int64(128 * 1024)
	if _, ok := v.(*execution.Registration); ok {
		limit = runtimewire.MaxRegistrationV2
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	b, e := io.ReadAll(r.Body)
	if e != nil || uniqueJSON(b) != nil {
		return core.ErrInvalid
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(v) != nil {
		return core.ErrInvalid
	}
	if registration, ok := v.(*execution.Registration); ok && registration.Program.Version != "oci-step/v2" && len(b) > 128*1024 {
		return core.ErrInvalid
	}
	if d.Decode(new(any)) != io.EOF {
		return core.ErrInvalid
	}
	return nil
}
func page(r *http.Request) (core.PageRequest, error) {
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return core.PageRequest{}, core.ErrInvalid
	}
	return pageValues(q)
}
func pageValues(q url.Values) (core.PageRequest, error) {
	p := core.PageRequest{Limit: 50}
	for k, vs := range q {
		if (k != "limit" && k != "cursor") || len(vs) != 1 {
			return p, core.ErrInvalid
		}
	}
	if vs, ok := q["limit"]; ok {
		n, e := strconv.Atoi(vs[0])
		if e != nil || n < 1 || n > 100 {
			return p, core.ErrInvalid
		}
		p.Limit = n
	}
	p.Cursor = q.Get("cursor")
	if len(p.Cursor) > 1024 {
		return p, core.ErrInvalid
	}
	return p, nil
}
func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" && r.Method == "GET" {
		write(w, 200, map[string]string{"status": "ok"})
		return
	}
	if r.URL.Path == "/readyz" && r.Method == "GET" {
		// A caller with no timeout must not hold an inspection slot while the check waits.
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if h.ready == nil || h.ready(ctx) != nil {
			fail(w, errors.New("not ready"))
			return
		}
		write(w, 200, map[string]string{"status": "ready"})
		return
	}
	if h.auth == nil {
		fail(w, ErrUnauthenticated)
		return
	}
	p, e := h.auth.Authenticate(r.Context(), r)
	if e != nil {
		fail(w, ErrUnauthenticated)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/v1/platform/") {
		h.platform(w, r, p)
		return
	}
	if !id(p.OrganizationID) || !id(p.Subject) || (p.Role != Reader && p.Role != Operator && p.Role != Admin) {
		fail(w, ErrUnauthenticated)
		return
	}
	gate := h.commands
	if r.Method == "GET" {
		gate = h.inspections
	}
	release, admitted := gate.Try(p.OrganizationID)
	if !admitted {
		w.Header().Set("Retry-After", "1")
		write(w, http.StatusTooManyRequests, map[string]any{"error": map[string]string{"code": "admission_overloaded", "message": "request capacity exhausted"}})
		return
	}
	defer release()
	if r.Method == "GET" && h.inspection != nil {
		local := *h
		local.store = h.inspection
		h = &local
	}
	if r.URL.Path == "/v1/me" && r.Method == "GET" {
		if r.URL.RawQuery != "" {
			fail(w, core.ErrInvalid)
			return
		}
		write(w, 200, map[string]any{"organization_id": p.OrganizationID, "subject": p.Subject, "role": p.Role})
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if len(parts) < 2 || parts[0] != "v1" || parts[1] != "experiments" {
		fail(w, core.ErrNotFound)
		return
	}
	if len(parts) > 2 && !pathID(parts[2]) {
		fail(w, core.ErrInvalid)
		return
	}
	if r.Method != "GET" && p.Role == Reader {
		fail(w, core.ErrDenied)
		return
	}
	if r.Method != "GET" && r.URL.RawQuery != "" {
		fail(w, core.ErrInvalid)
		return
	}
	if len(parts) == 2 {
		switch r.Method {
		case "POST":
			if p.Role != Admin {
				fail(w, core.ErrDenied)
				return
			}
			var b struct {
				ID              string            `json:"id"`
				Budget          budget            `json:"budget"`
				ExecutionLimits *execution.Limits `json:"execution_limits,omitempty"`
			}
			if e = decode(w, r, &b); e == nil && !pathID(b.ID) {
				e = core.ErrInvalid
			}
			if e != nil {
				fail(w, e)
				return
			}
			var x core.Experiment
			k := core.Scope{OrganizationID: p.OrganizationID, ExperimentID: b.ID}
			if b.ExecutionLimits != nil {
				if store, ok := h.store.(interface {
					CreateExecution(context.Context, core.Scope, core.Budget, execution.Limits) (core.Experiment, error)
				}); ok {
					x, e = store.CreateExecution(r.Context(), k, core.Budget(b.Budget), *b.ExecutionLimits)
				} else {
					e = core.ErrInvalid
				}
			} else {
				x, e = h.store.Create(r.Context(), k, core.Budget(b.Budget))
			}
			if e != nil {
				fail(w, e)
				return
			}
			write(w, 201, exp(x))
			return
		case "GET":
			q, e := page(r)
			if e != nil {
				fail(w, e)
				return
			}
			v, e := h.store.List(r.Context(), p.OrganizationID, q)
			if e != nil {
				fail(w, e)
				return
			}
			items := make([]experiment, 0, len(v.Items))
			for _, x := range v.Items {
				items = append(items, exp(x))
			}
			write(w, 200, map[string]any{"experiments": items, "next_cursor": v.Next})
			return
		}
	}
	if len(parts) < 3 {
		fail(w, core.ErrNotFound)
		return
	}
	k := core.Scope{OrganizationID: p.OrganizationID, ExperimentID: parts[2]}
	if len(parts) == 4 && parts[3] == "policy" && r.Method == "GET" {
		if r.URL.RawQuery != "" {
			fail(w, core.ErrInvalid)
			return
		}
		if store, ok := h.store.(interface {
			Policy(context.Context, core.Scope) (core.Policy, error)
		}); ok {
			out, e := store.Policy(r.Context(), k)
			respond(w, 200, out, e)
			return
		}
		fail(w, core.ErrInvalid)
		return
	}
	if len(parts) == 4 && parts[3] == "retention" && r.Method == "GET" {
		if r.URL.RawQuery != "" {
			fail(w, core.ErrInvalid)
			return
		}
		store, ok := h.store.(interface {
			Retention(context.Context, core.Scope) (core.RetentionStatus, error)
		})
		if !ok {
			fail(w, core.ErrInvalid)
			return
		}
		out, e := store.Retention(r.Context(), k)
		respond(w, 200, out, e)
		return
	}
	if h.inputs(w, r, k, p, parts) {
		return
	}
	if h.execution(w, r, k, parts) {
		return
	}
	if len(parts) == 3 && r.Method == "GET" {
		if r.URL.RawQuery != "" {
			fail(w, core.ErrInvalid)
			return
		}
		x, e := h.store.Get(r.Context(), k)
		if e != nil {
			fail(w, e)
			return
		}
		write(w, 200, exp(x))
		return
	}
	if len(parts) == 4 && parts[3] == "commands" && r.Method == "POST" {
		var b struct {
			OperationID      string           `json:"operation_id"`
			IdempotencyKey   string           `json:"idempotency_key"`
			Kind             core.CommandKind `json:"kind"`
			ExpectedRevision uint64           `json:"expected_revision"`
			Payload          json.RawMessage  `json:"payload"`
		}
		if e = decode(w, r, &b); e != nil {
			fail(w, e)
			return
		}
		if (b.Kind == core.CommandRevoke || b.Kind == core.CommandCloseRetention || b.Kind == core.CommandPinEvidence) && p.Role != Admin {
			fail(w, core.ErrDenied)
			return
		}
		trim := strings.TrimSpace(string(b.Payload))
		if !pathID(b.OperationID) || !id(b.IdempotencyKey) || b.ExpectedRevision > math.MaxInt64 || len(b.Payload) > 65536 || len(trim) < 2 || trim[0] != '{' {
			fail(w, core.ErrInvalid)
			return
		}
		v, e := h.store.Accept(r.Context(), k, core.Command{OperationID: b.OperationID, IdempotencyKey: b.IdempotencyKey, Kind: b.Kind, ExpectedRevision: b.ExpectedRevision, Payload: []byte(b.Payload)})
		if e != nil {
			fail(w, e)
			return
		}
		write(w, 202, rec(v))
		return
	}
	if len(parts) == 5 && parts[3] == "operations" && r.Method == "GET" {
		if !pathID(parts[4]) || r.URL.RawQuery != "" {
			fail(w, core.ErrInvalid)
			return
		}
		v, e := h.store.Receipt(r.Context(), k, parts[4])
		if e != nil {
			fail(w, e)
			return
		}
		write(w, 200, rec(v))
		return
	}
	if len(parts) == 4 && parts[3] == "events" && r.Method == "GET" {
		q, e := page(r)
		if e != nil {
			fail(w, e)
			return
		}
		v, e := h.store.Events(r.Context(), k, q)
		if e != nil {
			fail(w, e)
			return
		}
		items := make([]eventDTO, 0, len(v.Items))
		for _, x := range v.Items {
			items = append(items, eventDTO{x.Sequence, x.Kind, x.OperationID})
		}
		write(w, 200, map[string]any{"events": items, "next_cursor": v.Next})
		return
	}
	fail(w, core.ErrNotFound)
}
