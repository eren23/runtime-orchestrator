package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
)

// Blocking at the repository boundary witnesses whether overload was rejected
// before any transaction-capable call. A quiet tenant is the positive control.
type admissionStore struct {
	core.Store
	entered chan string
	release chan struct{}
}

func (s *admissionStore) Get(ctx context.Context, k core.Scope) (core.Experiment, error) {
	s.entered <- k.OrganizationID
	select {
	case <-s.release:
	case <-ctx.Done():
		return core.Experiment{}, ctx.Err()
	}
	return core.Experiment{Scope: k}, nil
}
func (s *admissionStore) Create(ctx context.Context, k core.Scope, b core.Budget) (core.Experiment, error) {
	return s.Get(ctx, k)
}
func TestAdmissionBeforeStoreAndQuietTenant(t *testing.T) {
	for _, tc := range []struct {
		method         string
		global, tenant int
	}{{"GET", 8, 2}, {"POST", 4, 1}} {
		t.Run(tc.method, func(t *testing.T) {
			s := &admissionStore{Store: core.NewMemory(), entered: make(chan string, 20), release: make(chan struct{})}
			defer close(s.release)
			identities := map[string]Principal{}
			for i := 0; i < 10; i++ {
				key := fmt.Sprint(i)
				identities[key] = Principal{OrganizationID: key, Subject: key, Role: Admin}
			}
			h := NewHandler(s, NewDevelopmentAuthenticator(identities))
			call := func(tenant string) *httptest.ResponseRecorder {
				path, body := "/v1/experiments/run", ""
				if tc.method == "POST" {
					path = "/v1/experiments"
					body = `{"id":"run","budget":{"tokens":0,"micros":0}}`
				}
				r := httptest.NewRequest(tc.method, path, strings.NewReader(body))
				r.Header.Set("Authorization", "Bearer "+tenant)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, r)
				return w
			}
			start := func(tenant string) {
				go call(tenant)
				select {
				case <-s.entered:
				case <-time.After(time.Second):
					t.Fatal("allowed request did not reach store")
				}
			}
			overloaded := func(tenant string) {
				done := make(chan *httptest.ResponseRecorder, 1)
				go func() { done <- call(tenant) }()
				select {
				case w := <-done:
					if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" || !strings.Contains(w.Body.String(), `"code":"admission_overloaded"`) {
						t.Fatalf("overload: %d %s %v", w.Code, w.Body, w.Header())
					}
				case <-s.entered:
					t.Fatal("overloaded request reached transaction-capable store")
				case <-time.After(time.Second):
					t.Fatal("overload waited instead of rejecting")
				}
			}
			for i := 0; i < tc.tenant; i++ {
				start("0")
			}
			overloaded("0")
			for i := tc.tenant; i < tc.global; i++ {
				start(fmt.Sprint(i))
			}
			overloaded("9")
		})
	}
}
