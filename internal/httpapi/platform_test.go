package httpapi

import (
	"net/http/httptest"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/core"
)

// Server-owned platform authority grants no tenant role. Forged headers grant
// no platform authority. In-process requests need no database or listener.
func TestPlatformAuthorityHasNoTenantAuthority(t *testing.T) {
	auth := NewDevelopmentAuthenticator(map[string]Principal{
		"platform": {Subject: "platform", PlatformOperator: true},
		"admin":    {OrganizationID: "org", Subject: "admin", Role: Admin},
	})
	h := NewHandler(core.NewMemory(), auth)
	for _, tc := range []struct {
		method, path, token string
		want                int
	}{
		{"GET", "/v1/experiments/x", "platform", 401},
		{"POST", "/v1/platform/pools/p/admission", "admin", 403},
		{"POST", "/v1/platform/pools/p/admission", "platform", 404},
	} {
		t.Run(tc.token+tc.path, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, nil)
			r.Header.Set("Authorization", "Bearer "+tc.token)
			r.Header.Set("X-Platform-Operator", "true")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Fatalf("%s %s: got %d %s, want %d", tc.method, tc.path, w.Code, w.Body.String(), tc.want)
			}
		})
	}
}
