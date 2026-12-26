package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type temporalTLSFixture struct {
	workflowservice.UnimplementedWorkflowServiceServer
}

func (temporalTLSFixture) GetSystemInfo(context.Context, *workflowservice.GetSystemInfoRequest) (*workflowservice.GetSystemInfoResponse, error) {
	return &workflowservice.GetSystemInfoResponse{}, nil
}
func TestTemporalProtectedMTLSDial(t *testing.T) {
	h := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	cert := h.TLS.Certificates[0]
	h.Close()
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"example.com"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
	der, e := x509.CreateCertificate(rand.Reader, template, template, h.Certificate().PublicKey, cert.PrivateKey)
	if e != nil {
		t.Fatal(e)
	}
	cert.Certificate = [][]byte{der}
	parsed, _ := x509.ParseCertificate(der)
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	listener, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots, MinVersion: tls.VersionTLS12})))
	workflowservice.RegisterWorkflowServiceServer(server, temporalTLSFixture{})
	go server.Serve(listener)
	defer server.Stop()
	key, _ := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	raw, _ := json.Marshal(map[string]any{"ServerName": "example.com", "CA": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), "Certificate": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]}), "Key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})})
	path := filepath.Join(t.TempDir(), "temporal.json")
	os.WriteFile(path, raw, 0600)
	cfg := config{temporal: listener.Addr().String(), namespace: "default", temporalConfig: path}
	options, e := temporalOptions(cfg)
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	tc, e := client.DialContext(ctx, options)
	if e != nil {
		t.Fatal(e)
	}
	tc.Close()
	os.Chmod(path, 0644)
	if _, e = temporalOptions(cfg); e == nil {
		t.Fatal("public mTLS private key accepted")
	}
	if _, e = temporalOptions(config{temporal: "temporal.control.svc:7233"}); e == nil {
		t.Fatal("remote plaintext accepted")
	}
	if _, e = temporalOptions(config{temporal: "127.0.0.1:7233"}); e != nil {
		t.Fatal("local development compatibility", e)
	}
}
