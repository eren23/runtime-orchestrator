package main

import (
	"cmp"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// workflowFixture prints the arguments of the workflow role and their options. They come from the same two
// functions as in campaign/plane.sh: render of scripts/render_runtime.py and from_argv of scripts/effective_options.py.
// The values are not the defaults of from_argv, so each flag must reach the parsed options.
const workflowFixture = `import json
from scripts.render_runtime import render
from scripts.effective_options import from_argv
roles = ('api', 'workflow', 'control', 'execution', 'maintenance')
c = {'mode': 'disposable-smoke', 'admission': 'disabled', 'namespace': 'runtime-control', 'workload_namespace': 'runtime-work',
     'api_image': 'local/control@sha256:' + 'a' * 64, 'runner_image': 'local/runner@sha256:' + 'a' * 64,
     'oidc_issuer': 'https://issuer.invalid', 'oidc_audience': 'runtime', 'temporal_address': 'temporal-frontend.runtime-control.svc:7233',
     'temporal_namespace': 'runtime', 'cell': 'ha-alpha', 'gateway_url': '', 'gateways': [], 'runtime_class': 'gvisor', 'architecture': 'amd64',
     'recovery': 'none', 'max_workloads': 4, 'operator_secret_names': {r: 'runtime-' + r for r in roles},
     'object_store_configured': False, 'retention_configured': True, 'protected_bootstrap': True}
[workflow] = [i for i in render(c)['items'] if i['kind'] == 'Deployment' and i['metadata']['name'] == 'workflow']
args = workflow['spec']['template']['spec']['containers'][0]['args']
print(json.dumps({'Workflow': {'Args': args, 'Options': from_argv(args)}}))`

func TestProtectedParsedOptionsRejectSubstitutionBeforeDial(t *testing.T) {
	private, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(2), DNSNames: []string{"options.fixture"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &private.PublicKey, private)
	if err != nil {
		t.Fatal(err)
	}
	parsed, _ := x509.ParseCertificate(der)
	roots := x509.NewCertPool()
	roots.AddCert(parsed)
	certificate := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: private}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int64
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{certificate}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots})), grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		requests.Add(1)
		return handler(ctx, req)
	}))
	workflowservice.RegisterWorkflowServiceServer(server, temporalTLSFixture{})
	go server.Serve(listener)
	defer server.Stop()
	dir := t.TempDir()
	recordPath := filepath.Join(dir, "deployment.json")
	temporalPath := filepath.Join(dir, "temporal.json")
	recoveryPath := filepath.Join(dir, "recovery.json")
	key, _ := x509.MarshalPKCS8PrivateKey(private)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	rawTLS, _ := json.Marshal(map[string]any{"ServerName": "options.fixture", "CA": certPEM, "Certificate": certPEM, "Key": pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})})
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	command := exec.Command(cmp.Or(os.Getenv("PYTHON"), "python3"), "-c", workflowFixture)
	command.Dir = root
	generated, err := command.Output()
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Workflow struct {
			Args    []string
			Options map[string]any
		}
	}
	if err = json.Unmarshal(generated, &fixture); err != nil {
		t.Fatal(err)
	}
	options := fixture.Workflow.Options
	if options == nil {
		t.Fatal("generated protected options missing")
	}
	originalAddress := options["temporal_address"].(string)
	options["temporal_address"] = listener.Addr().String()
	paths := options["files"].(map[string]any)
	substitutions := map[string]string{paths["deployment"].(string): recordPath, paths["temporal"].(string): temporalPath, paths["recovery"].(string): recoveryPath, originalAddress: listener.Addr().String()}
	paths["deployment"] = recordPath
	paths["temporal"] = temporalPath
	paths["recovery"] = recoveryPath
	base := append([]string{}, fixture.Workflow.Args...)
	for i, arg := range base {
		if replacement, ok := substitutions[arg]; ok {
			base[i] = replacement
		}
	}

	rawOptions, _ := json.Marshal(options)
	files := map[string][]byte{"temporal.json": rawTLS, "recovery.json": []byte("{}"), "effective-options.json": rawOptions}
	hashes := map[string]string{}
	for name, raw := range files {
		if err = os.WriteFile(filepath.Join(dir, name), raw, 0600); err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(raw)
		hashes[name] = hex.EncodeToString(sum[:])
	}
	record, _ := json.Marshal(map[string]any{"Version": 1, "Source": "reviewed-source", "Ops": "reviewed-ops", "Binding": "fixture", "ExpiresAt": time.Now().Add(time.Hour), "Files": hashes})
	if err = os.WriteFile(recordPath, record, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ORCHESTRATOR_DATABASE_URL", "")

	// With accepted bytes and unchanged parsed options the actual worker startup
	// reaches a real authenticated RPC. The fixture intentionally implements no
	// namespace/poll service, so it cannot perform workflow work.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	err = run(ctx, base, io.Discard)
	cancel()
	if requests.Load() == 0 || errors.Is(err, core.ErrConflict) {
		t.Fatalf("positive parsed startup never dialed: %v requests=%d", err, requests.Load())
	}
	mutations := [][]string{{"--namespace", "other"}, {"--temporal-address", "localhost:" + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)}, {"--cell-id", "other"}, {"--routing-generation", "2"}, {"--oidc-issuer", "https://other.invalid"}, {"--oidc-audience", "other"}, {"--development-auth"}, {"--max-logical-agents", "999"}, {"--api-max-replicas", "1"}, {"--product-db-budget", "23"}, {"--timeout", "11s"}, {"--listen", "127.0.0.1:8081"}, {"--subject-map", recoveryPath}}
	for _, mutation := range mutations {
		args := append(append([]string{}, base...), mutation...)
		before := requests.Load()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err = run(ctx, args, io.Discard)
		cancel()
		if !errors.Is(err, core.ErrConflict) {
			t.Fatalf("accepted files unchanged, substitution %v reached wrong verdict %v", mutation, err)
		}
		if requests.Load() != before {
			t.Fatalf("substitution %v dialed", mutation)
		}
	}
	args := append([]string{}, base...)
	args[0] = "serve"
	if err = run(context.Background(), args, io.Discard); !errors.Is(err, core.ErrConflict) {
		t.Fatalf("role substitution: %v", err)
	}
	if err = os.Remove(filepath.Join(dir, "effective-options.json")); err != nil {
		t.Fatal(err)
	}
	if err = run(context.Background(), base, io.Discard); err == nil {
		t.Fatal("missing protected options bypass")
	}
}
