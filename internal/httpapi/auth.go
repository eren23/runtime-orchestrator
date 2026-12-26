// Package httpapi exposes tenant-scoped control and inspection over HTTP.
package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
)

type Role string

const (
	Reader   Role = "reader"
	Operator Role = "operator"
	Admin    Role = "admin"
)

type Principal struct {
	// Server-owned identity mapping only; tenant role names never imply this.
	PlatformOperator        bool
	OrganizationID, Subject string
	Role                    Role
}

var ErrUnauthenticated = errors.New("unauthenticated")

// Authenticator derives all authority server-side. Never derive OrganizationID
// or Role from caller-supplied scope headers or unsigned token claims.
type Authenticator interface {
	Authenticate(context.Context, *http.Request) (Principal, error)
}

type developmentAuthenticator struct{ tokens map[string]Principal }

// NewDevelopmentAuthenticator explicitly opts into static development bearer
// credentials. It is not production OIDC authentication or a default fallback.
func NewDevelopmentAuthenticator(tokens map[string]Principal) Authenticator {
	copy := make(map[string]Principal, len(tokens))
	for k, v := range tokens {
		if k != "" {
			copy[k] = v
		}
	}
	return &developmentAuthenticator{copy}
}
func (a *developmentAuthenticator) Authenticate(ctx context.Context, r *http.Request) (Principal, error) {
	if e := ctx.Err(); e != nil {
		return Principal{}, e
	}
	h := r.Header.Values("Authorization")
	if len(h) != 1 || !strings.HasPrefix(h[0], "Bearer ") {
		return Principal{}, ErrUnauthenticated
	}
	p, ok := a.tokens[strings.TrimPrefix(h[0], "Bearer ")]
	if !ok {
		return Principal{}, ErrUnauthenticated
	}
	return p, nil
}
