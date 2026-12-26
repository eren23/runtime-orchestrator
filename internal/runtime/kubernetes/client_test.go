package kubernetes

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func ca(t *testing.T) ([]byte, []byte) {
	t.Helper()
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fixture"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(48 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, e := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if e != nil {
		t.Fatal(e)
	}
	raw, _ := x509.MarshalPKCS8PrivateKey(key)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: raw})
}
func TestWireCreateHasDurableIntentAndLostReplyDoesNotRecreate(t *testing.T) {
	calls := 0
	h := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer operator" {
			t.Error("missing auth")
		}
		if r.Method == "POST" {
			calls++
			http.Error(w, "lost", 503)
			return
		}
		http.NotFound(w, r)
	}))
	defer h.Close()
	cert, key := ca(t)
	cfg := Config{Endpoint: h.URL, Namespace: "workloads", Token: "operator", CA: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: h.Certificate().Raw}), RunnerCA: cert, RunnerCAKey: key, RuntimeClass: "gvisor", Architecture: "amd64", Isolation: "gvisor", Recovery: "none", Argv: []string{"/app"}}
	c, e := New(cfg)
	if e != nil {
		t.Fatal(e)
	}
	p := runtimewire.Placement{Binding: runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: strings.Repeat("a", 64)}, Pool: runtimewire.Pool{Image: "x/y@sha256:" + strings.Repeat("b", 64), CPU: 100, Memory: 64 << 20, ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15, Maximum: core.Budget{Micros: 10}}, InputDigest: strings.Repeat("d", 64), Credential: []byte(strings.Repeat("k", 32)), Deadline: time.Now().Add(time.Minute)}
	var saved runtimewire.Object
	saves := 0
	save := func(o runtimewire.Object) error {
		saved = o
		saves++
		if calls != 0 {
			t.Fatal("dispatch occurred before saved intent")
		}
		return nil
	}
	_, e = c.Progress(context.Background(), p, saved, save)
	if e == nil || calls != 1 || saves != 1 {
		t.Fatal(e, calls, saves)
	}
	_, e = c.Progress(context.Background(), p, saved, func(runtimewire.Object) error { t.Fatal("missing create adopted"); return nil })
	if e == nil || calls != 1 {
		t.Fatal("blind create retry", e, calls)
	}
	if _, e = c.Inspect(context.Background(), p); e == nil || calls != 1 {
		t.Fatal("Inspect mutated", e, calls)
	}
}
