package main

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"go.temporal.io/sdk/client"
	"io"
	"os"
)

// Standard Temporal mTLS authenticates infrastructure clients to the private
// frontend. It is not tenant authorization or a new namespace authorizer.
func temporalOptions(c config) (client.Options, error) {
	options := client.Options{HostPort: c.temporal, Namespace: c.namespace, Logger: quietLogger{}}
	if c.temporalConfig == "" {
		if !loopback(c.temporal) {
			return options, core.ErrDenied
		}
		return options, nil
	}
	f, e := os.Open(c.temporalConfig)
	if e != nil {
		return options, core.ErrDenied
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 262144 {
		return options, core.ErrDenied
	}
	var v struct {
		ServerName           string
		CA, Certificate, Key []byte
	}
	d := json.NewDecoder(io.LimitReader(f, 262145))
	d.DisallowUnknownFields()
	if d.Decode(&v) != nil || d.Decode(new(any)) != io.EOF || v.ServerName == "" {
		return options, core.ErrInvalid
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(v.CA) {
		return options, core.ErrInvalid
	}
	pair, e := tls.X509KeyPair(v.Certificate, v.Key)
	if e != nil {
		return options, core.ErrInvalid
	}
	options.ConnectionOptions.TLS = &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, ServerName: v.ServerName, Certificates: []tls.Certificate{pair}}
	return options, nil
}
