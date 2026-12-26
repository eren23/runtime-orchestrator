package main

import (
	"crypto/x509"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRuntimeRejectsRemovedCalibrationPurpose(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runtime.json")
	raw := `{"Version":1,"Mode":"production","CatalogOnly":true,"Purpose":"calibration-v1","Gateways":[],"Pools":[{"Pool":{"provider_binding":"` + strings.Repeat("a", 64) + `","qualification":"contract-tested-unqualified","admission":"disposable-smoke","step_version":2,"progress_version":1},"Kubernetes":{"PodPolicyVersion":2}}]}`
	if err := os.WriteFile(path, []byte(raw), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadRuntime(path); err == nil {
		t.Fatal("removed calibration purpose was accepted")
	}
}

func TestRuntimeConfigRejectsUnavailableAndExposedDevelopment(t *testing.T) {
	if e := validateServing(config{listen: ":8080", dev: true}); e == nil {
		t.Fatal("exposed development")
	}
	if e := validateServing(config{listen: ":8080"}); e == nil {
		t.Fatal("plaintext exposed")
	}
	path := filepath.Join(t.TempDir(), "runtime.json")
	os.WriteFile(path, []byte(`{"Version":1,"Mode":"production","MasterKey":"a2tra2tra2tra2tra2tra2tra2tra2tra2tra2tra2tra2s=","Pools":[],"Gateways":[]}`), 0600)
	if _, e := loadRuntime(path); e == nil {
		t.Fatal("missing production storage/retention admitted")
	}
}

func TestNativeTLSConfigurationPositiveControl(t *testing.T) {
	h := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer h.Close()
	cert := h.TLS.Certificates[0]
	key, e := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if e != nil {
		t.Fatal(e)
	}
	dir := t.TempDir()
	cp, kp := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	os.WriteFile(cp, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), 0600)
	os.WriteFile(kp, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key}), 0600)
	c := config{listen: ":8443", tlsCert: cp, tlsKey: kp, issuer: "https://issuer.invalid", audience: "runtime", subjects: "/operator/subjects.json"}
	if e := validateServing(c); e != nil {
		t.Fatal(e)
	}
	c.dev = true
	if e := validateServing(c); e == nil {
		t.Fatal("exposed development accepted even with TLS")
	}
	c.dev = false
	os.Chmod(kp, 0644)
	if e := validateServing(c); e == nil {
		t.Fatal("public private key accepted")
	}
}

func TestExplicitEmptyGatewayCatalogLoads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "runtime.json")
	raw := `{"Version":1,"Mode":"production","CatalogOnly":true,"Pools":[{}],"Gateways":[]}`
	if e := os.WriteFile(path, []byte(raw), 0600); e != nil {
		t.Fatal(e)
	}
	c, e := loadRuntime(path)
	if e != nil || len(c.Gateways) != 0 {
		t.Fatalf("explicit empty catalog refused: %v", e)
	}
}
