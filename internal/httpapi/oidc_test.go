package httpapi

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOIDCVerifiedIdentityAndServerAuthority(t *testing.T) {
	key, e := rsa.GenerateKey(rand.Reader, 2048)
	if e != nil {
		t.Fatal(e)
	}
	var server *httptest.Server
	enc := func(v any) string {
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		return base64.RawURLEncoding.EncodeToString(b)
	}
	server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/openid-configuration":
			json.NewEncoder(w).Encode(map[string]any{"issuer": server.URL, "jwks_uri": server.URL + "/keys", "id_token_signing_alg_values_supported": []string{"RS256"}})
		case "/keys":
			json.NewEncoder(w).Encode(map[string]any{"keys": []any{map[string]any{"kty": "RSA", "alg": "RS256", "use": "sig", "kid": "one", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": "AQAB"}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	auth, e := NewOIDCAuthenticator(context.Background(), OIDCConfig{Issuer: server.URL, Audience: "orchestrator-api", HTTPClient: server.Client(), Subjects: map[string]Principal{"known": {OrganizationID: "server-org", Role: Reader}}})
	if e != nil {
		t.Fatal(e)
	}
	sign := func(claims map[string]any) string {
		input := enc(map[string]any{"alg": "RS256", "kid": "one", "typ": "JWT"}) + "." + enc(claims)
		sum := sha256.Sum256([]byte(input))
		sig, e := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, sum[:])
		if e != nil {
			t.Fatal(e)
		}
		return input + "." + base64.RawURLEncoding.EncodeToString(sig)
	}
	cases := []struct {
		name, issuer, audience, subject string
		expiry, nbf                     int64
		valid                           bool
	}{{"valid", server.URL, "orchestrator-api", "known", time.Now().Add(time.Hour).Unix(), 0, true}, {"wrong issuer", "https://other.invalid", "orchestrator-api", "known", time.Now().Add(time.Hour).Unix(), 0, false}, {"wrong audience", server.URL, "other", "known", time.Now().Add(time.Hour).Unix(), 0, false}, {"expired", server.URL, "orchestrator-api", "known", time.Now().Add(-time.Hour).Unix(), 0, false}, {"unknown subject", server.URL, "orchestrator-api", "unknown", time.Now().Add(time.Hour).Unix(), 0, false}, {"not yet valid", server.URL, "orchestrator-api", "known", time.Now().Add(time.Hour).Unix(), time.Now().Add(time.Hour).Unix(), false}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			token := sign(map[string]any{"iss": c.issuer, "aud": c.audience, "sub": c.subject, "exp": c.expiry, "nbf": c.nbf, "organization_id": "forged", "role": "admin"})
			r := httptest.NewRequest("GET", "/", nil)
			r.Header.Set("Authorization", "Bearer "+token)
			p, e := auth.Authenticate(context.Background(), r)
			if c.valid {
				if e != nil || p.OrganizationID != "server-org" || p.Role != Reader || p.Subject != "known" {
					t.Fatal(p, e)
				}
			} else if e == nil {
				t.Fatal("accepted invalid identity", p)
			}
		})
	}
	good := sign(map[string]any{"iss": server.URL, "aud": "orchestrator-api", "sub": "known", "exp": time.Now().Add(time.Hour).Unix()})
	pieces := strings.Split(good, ".")
	pieces[1] = enc(map[string]any{"iss": server.URL, "aud": "orchestrator-api", "sub": "unknown", "exp": time.Now().Add(time.Hour).Unix()})
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Authorization", "Bearer "+strings.Join(pieces, "."))
	if _, e = auth.Authenticate(context.Background(), r); e == nil {
		t.Fatal("accepted forged signature")
	}
	if _, e = NewOIDCAuthenticator(context.Background(), OIDCConfig{Issuer: "http://issuer.invalid", Audience: "api"}); e == nil {
		t.Fatal("insecure issuer accepted")
	}
}
