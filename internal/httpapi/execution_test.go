package httpapi

import (
	"bytes"
	"context"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestExecutionRoutesReportUnsupportedBackend(t *testing.T) {
	auth := NewDevelopmentAuthenticator(map[string]Principal{"test-token": {OrganizationID: "org", Subject: "s", Role: Operator}})
	h := NewHandler(core.NewMemory(), auth)
	for _, path := range []string{"/v1/experiments/r/agents", "/v1/experiments/r/agents/a/events"} {
		req := httptest.NewRequest("POST", path, bytes.NewBufferString(`{}`))
		req.Header.Set("Authorization", "Bearer test-token")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != 503 {
			t.Fatal(path, w.Code, w.Body.String())
		}
	}
}

func TestStrictJSONRejectsDuplicateKeys(t *testing.T) {
	var out struct {
		ID string `json:"id"`
	}
	r := httptest.NewRequest("POST", "/", bytes.NewBufferString(`{"id":"first","id":"second"}`))
	w := httptest.NewRecorder()
	if e := decode(w, r, &out); e == nil {
		t.Fatal("ambiguous duplicate JSON fields accepted")
	}
}

// retryWitness records each retry that reaches the store. The nil PublicStore only opens the agent routes.
type retryWitness struct {
	*core.Memory
	execution.PublicStore
	calls int
}

func (s *retryWitness) RetryAgent(_ context.Context, _ core.Scope, _ string, r execution.Retry) (execution.Receipt, error) {
	s.calls++
	return execution.Receipt{Namespace: "retries", ID: r.OperationID, State: "accepted"}, nil
}

// The automatic retry lane owns the identifier form auto-retry-<generation>. A client retry with that prefix in
// its operation ID or in its idempotency key gets 400 with a reason, and does not reach the store.
func TestClientRetryCannotUseAutomaticIdentifier(t *testing.T) {
	auth := NewDevelopmentAuthenticator(map[string]Principal{"test-token": {OrganizationID: "org", Subject: "s", Role: Operator}})
	s := &retryWitness{Memory: core.NewMemory()}
	h := NewHandler(s, auth)
	post := func(operation, key string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"version":1,"operation_id":%q,"idempotency_key":%q,"expected_revision":1,"expected_generation":1}`, operation, key)
		req := httptest.NewRequest("POST", "/v1/experiments/r/agents/a/retry", bytes.NewBufferString(body))
		req.Header.Set("Authorization", "Bearer test-token")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}
	if w := post("manual-1", "manual-1"); w.Code != 202 || s.calls != 1 {
		t.Fatal("control: a client retry did not reach the store", w.Code, s.calls, w.Body.String())
	}
	for _, c := range [][2]string{{"auto-retry-1", "client-key"}, {"client-operation", "auto-retry-1"}} {
		w := post(c[0], c[1])
		if w.Code != 400 || !strings.Contains(w.Body.String(), "auto-retry-") || s.calls != 1 {
			t.Fatalf("a client retry used the identifier of the lane: operation=%s key=%s status=%d store calls=%d body=%s", c[0], c[1], w.Code, s.calls, strings.TrimSpace(w.Body.String()))
		}
	}
}
