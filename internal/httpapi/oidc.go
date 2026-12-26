package httpapi

import (
	"context"
	"errors"
	"github.com/coreos/go-oidc/v3/oidc"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// OIDCConfig binds one HTTPS issuer and a dedicated API audience to a
// server-managed subject directory. Token organization/role claims are ignored.
// Deployments must obtain ID tokens for this audience through their OIDC login
// flow; opaque OAuth access tokens are not accepted by this authenticator.
type OIDCConfig struct {
	Issuer, Audience string
	Subjects         map[string]Principal
	HTTPClient       *http.Client
}
type oidcAuthenticator struct {
	verifier *oidc.IDTokenVerifier
	subjects map[string]Principal
}
type httpsTransport struct{ base http.RoundTripper }

func (t httpsTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Scheme != "https" {
		return nil, errors.New("OIDC requires HTTPS")
	}
	return t.base.RoundTrip(r)
}
func NewOIDCAuthenticator(ctx context.Context, c OIDCConfig) (Authenticator, error) {
	u, e := url.Parse(c.Issuer)
	if e != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || !id(c.Audience) {
		return nil, errors.New("invalid OIDC configuration")
	}
	client := http.Client{Timeout: 5 * time.Second}
	if c.HTTPClient != nil {
		client = *c.HTTPClient
	}
	if client.Timeout == 0 || client.Timeout > 5*time.Second {
		client.Timeout = 5 * time.Second
	}
	transport := client.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	client.Transport = httpsTransport{transport}
	discovery, cancel := context.WithTimeout(oidc.ClientContext(ctx, &client), 5*time.Second)
	defer cancel()
	provider, e := oidc.NewProvider(discovery, c.Issuer)
	if e != nil {
		return nil, e
	}
	subjects := make(map[string]Principal, len(c.Subjects))
	for subject, p := range c.Subjects {
		if !id(subject) || !(id(p.OrganizationID) && (p.Role == Reader || p.Role == Operator || p.Role == Admin) || p.PlatformOperator && p.OrganizationID == "" && p.Role == "") {
			return nil, errors.New("invalid OIDC subject mapping")
		}
		p.Subject = subject
		subjects[subject] = p
	}
	// The verifier owns a remote key set with the supplied HTTPS-only client.
	// VerifierContext retains the client but not the discovery timeout lifetime.
	verifier := provider.VerifierContext(oidc.ClientContext(context.Background(), &client), &oidc.Config{ClientID: c.Audience, SupportedSigningAlgs: []string{oidc.RS256}})
	return &oidcAuthenticator{verifier: verifier, subjects: subjects}, nil
}
func (a *oidcAuthenticator) Authenticate(ctx context.Context, r *http.Request) (Principal, error) {
	h := r.Header.Values("Authorization")
	if len(h) != 1 || !strings.HasPrefix(h[0], "Bearer ") || len(h[0]) > 16*1024 {
		return Principal{}, ErrUnauthenticated
	}
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	token, e := a.verifier.Verify(bounded, strings.TrimPrefix(h[0], "Bearer "))
	if e != nil {
		return Principal{}, ErrUnauthenticated
	}
	var claims struct {
		NotBefore int64 `json:"nbf"`
	}
	if token.Claims(&claims) != nil || claims.NotBefore > time.Now().Unix() {
		return Principal{}, ErrUnauthenticated
	}
	p, ok := a.subjects[token.Subject]
	if !ok {
		return Principal{}, ErrUnauthenticated
	}
	return p, nil
}
