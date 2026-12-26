package httpapi

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestAuthorizationAndContracts(t *testing.T) {
	s := core.NewMemory()
	auth := NewDevelopmentAuthenticator(map[string]Principal{"admin": {OrganizationID: "org", Subject: "a", Role: Admin}, "reader": {OrganizationID: "org", Subject: "r", Role: Reader}, "other": {OrganizationID: "other", Subject: "x", Role: Admin}})
	h := NewHandler(s, auth, WithReadiness(func(context.Context) error { return nil }))
	request := func(method, path, token, body string, want int) map[string]any {
		t.Helper()
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("X-Organization-ID", "org")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
		var out map[string]any
		json.Unmarshal(w.Body.Bytes(), &out)
		return out
	}
	request("POST", "/v1/experiments", "admin", `{"id":"run","budget":{"tokens":10,"micros":100}}`, 201)
	out := request("GET", "/v1/experiments/run", "admin", "", 200)
	if out["id"] != "run" || out["revision"] != float64(1) || out["organization_id"] != nil {
		t.Fatal(out)
	}
	request("GET", "/v1/experiments/run", "other", "", 404)
	request("GET", "/v1/experiments/run/events", "other", "", 404)
	request("POST", "/v1/experiments/run/commands", "reader", `{}`, 403)
	body := `{"operation_id":"op","idempotency_key":"key","kind":"update","expected_revision":1,"payload":{"schema_version":1,"type":"policy.patch","pause_new_admission":false}}`
	request("POST", "/v1/experiments/run/commands", "admin", body, 202)
	request("POST", "/v1/experiments/run/commands", "admin", body, 202)
	request("POST", "/v1/experiments/run/commands", "admin", strings.Replace(body, `"pause_new_admission":false`, `"pause_new_admission":true`, 1), 409)
	out = request("GET", "/v1/experiments/run/events", "admin", "", 200)
	events := out["events"].([]any)
	if events[1].(map[string]any)["payload"] != nil {
		t.Fatal("raw private payload leaked", out)
	}
	request("GET", "/v1/experiments", "bad", "", 401)
	request("POST", "/v1/experiments", "admin", `{"id":"x","budget":{"tokens":1,"micros":1},"organization_id":"forged"}`, 400)
	request("POST", "/v1/experiments", "admin", `{"id":"x","budget":{"tokens":1,"micros":1}} {}`, 400)
	request("GET", "/v1/experiments?limit=abc", "admin", "", 400)
	request("GET", "/v1/experiments?limit=1&limit=2", "admin", "", 400)
	request("GET", "/v1/experiments?unknown=1", "admin", "", 400)
	request("POST", "/v1/experiments/run/commands", "admin", strings.Replace(body, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`, `[]`, 1), 400)
	request("POST", "/v1/experiments", "admin", `{"id":"x","budget":{"tokens":9223372036854775808,"micros":1}}`, 400)
	request("POST", "/v1/experiments", "admin", strings.Repeat(" ", 128*1024)+`{}`, 400)
	request("GET", "/healthz", "", "", 200)
	request("GET", "/readyz", "", "", 200)
	_ = http.MethodGet
}

// The run ID is the idempotency identity of a create.
func TestCreateReplayReturnsStoredRun(t *testing.T) {
	h := NewHandler(core.NewMemory(), NewDevelopmentAuthenticator(map[string]Principal{"admin": {OrganizationID: "org", Subject: "a", Role: Admin}}))
	for _, v := range []struct {
		body string
		want int
	}{{`{"id":"run","budget":{"tokens":10,"micros":100}}`, 201}, {`{"id":"run","budget":{"tokens":10,"micros":100}}`, 201}, {`{"id":"run","budget":{"tokens":11,"micros":100}}`, 409}} {
		r := httptest.NewRequest("POST", "/v1/experiments", strings.NewReader(v.body))
		r.Header.Set("Authorization", "Bearer admin")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != v.want || v.want == 201 && !strings.Contains(w.Body.String(), `"id":"run"`) {
			t.Fatalf("POST %s: got %d %s, want %d", v.body, w.Code, w.Body.String(), v.want)
		}
	}
}

// A caller with no timeout must not hold an inspection slot while the readiness check waits.
func TestReadinessCheckHasItsOwnBound(t *testing.T) {
	h := NewHandler(core.NewMemory(), nil, WithReadiness(func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	code := make(chan int, 1)
	start := time.Now()
	go func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil).WithContext(ctx))
		code <- w.Code
	}()
	select {
	case got := <-code:
		if elapsed := time.Since(start).Round(time.Millisecond); got != 503 || elapsed < 1500*time.Millisecond || elapsed > 4*time.Second {
			t.Fatalf("/readyz with a check that waits: got %d after %s, want 503 after 2 s", got, elapsed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("/readyz with a check that waits gave no answer in 5 s to a request with no deadline")
	}
}
func TestReadinessFailsClosed(t *testing.T) {
	h := NewHandler(core.NewMemory(), nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
	if w.Code != 503 {
		t.Fatal(w.Code)
	}
}
func TestOperatorAuthorityAndSafeErrors(t *testing.T) {
	s := core.NewMemory()
	_, e := s.Create(context.Background(), core.Scope{OrganizationID: "org", ExperimentID: "run"}, core.Budget{})
	if e != nil {
		t.Fatal(e)
	}
	h := NewHandler(s, NewDevelopmentAuthenticator(map[string]Principal{"op": {OrganizationID: "org", Subject: "operator", Role: Operator}}))
	for _, v := range []struct {
		path, body string
		status     int
	}{{"/v1/experiments", `{"id":"no","budget":{"tokens":0,"micros":0}}`, 403}, {"/v1/experiments/run/commands", `{"operation_id":"revoke","idempotency_key":"key","kind":"revoke","expected_revision":1,"payload":{}}`, 403}, {"/v1/experiments/run/commands", `{"operation_id":"cancel","idempotency_key":"key","kind":"cancel","expected_revision":1,"payload":{}}`, 202}} {
		r := httptest.NewRequest("POST", v.path, strings.NewReader(v.body))
		r.Header.Set("Authorization", "Bearer op")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != v.status {
			t.Fatal(w.Code, w.Body.String())
		}
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest("GET", "/readyz", nil))
	var got struct {
		Error struct{ Code, Message string }
	}
	if e = json.Unmarshal(w.Body.Bytes(), &got); e != nil || got.Error.Code != "unavailable" || got.Error.Message != "service unavailable" {
		t.Fatal(w.Body.String(), e)
	}
}

func TestPublicIdentifiersRemainAddressable(t *testing.T) {
	for _, separator := range []string{"/", `\`} {
		t.Run(separator, func(t *testing.T) {
			s := core.NewMemory()
			h := NewHandler(s, NewDevelopmentAuthenticator(map[string]Principal{"admin": {OrganizationID: "org", Subject: "admin", Role: Admin}}))
			request := func(method, path string, body any, want int) {
				t.Helper()
				b, _ := json.Marshal(body)
				r := httptest.NewRequest(method, path, strings.NewReader(string(b)))
				r.Header.Set("Authorization", "Bearer admin")
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				if w.Code != want {
					t.Errorf("%s %s: got %d want %d: %s", method, path, w.Code, want, w.Body.String())
				}
			}
			request("POST", "/v1/experiments", map[string]any{"id": "a" + separator + "b", "budget": map[string]int{"tokens": 0, "micros": 0}}, 400)
			request("POST", "/v1/experiments", map[string]any{"id": "addressable", "budget": map[string]int{"tokens": 0, "micros": 0}}, 201)
			request("GET", "/v1/experiments/addressable", nil, 200)
			request("POST", "/v1/experiments/addressable/commands", map[string]any{"operation_id": "a" + separator + "b", "idempotency_key": "bad", "kind": "update", "expected_revision": 1, "payload": map[string]any{"schema_version": 1, "type": "policy.patch", "pause_new_admission": false}}, 400)
			request("POST", "/v1/experiments/addressable/commands", map[string]any{"operation_id": "addressable-op", "idempotency_key": "valid", "kind": "update", "expected_revision": 1, "payload": map[string]any{"schema_version": 1, "type": "policy.patch", "pause_new_admission": false}}, 202)
			request("GET", "/v1/experiments/addressable/operations/addressable-op", nil, 200)
		})
	}
}

// Both views use a 63-bit cursor. A repeated key or an overflow must fail before a store read.
func TestJournalPage(t *testing.T) {
	for _, view := range []string{"", "&view=metadata"} {
		q, cursor, meta, err := journalPage(httptest.NewRequest("GET", "/?cursor=9223372036854775807&limit=2"+view, nil))
		if err != nil || q.Limit != 2 || cursor != 1<<63-1 || meta != (view != "") {
			t.Fatal(q, cursor, meta, err)
		}
		for _, invalid := range []string{"cursor=9223372036854775808", "cursor=x", "cursor=1&cursor=1", "limit=0", "view=", "view=other", "view=metadata&view=metadata", "extra=1"} {
			if _, _, _, err := journalPage(httptest.NewRequest("GET", "/?"+invalid+view, nil)); err != core.ErrInvalid {
				t.Fatal(invalid, view, err)
			}
		}
	}
}
