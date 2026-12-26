package kubernetes

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The independent server sees rotated projected bytes, and no request on an
// unreadable credential. Lost mutating responses must not trigger a retry.
func TestProjectedTokenRotationAndFailure(t *testing.T) {
	var seen []string
	h := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get("Authorization"))
		w.WriteHeader(503)
	}))
	defer h.Close()
	cert, key := ca(t)
	c, e := New(Config{Endpoint: h.URL, Namespace: "workloads", Token: "initial", CA: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: h.Certificate().Raw}), RunnerCA: cert, RunnerCAKey: key, RuntimeClass: "gvisor", Architecture: "amd64", Isolation: "gvisor", Recovery: "none", Argv: []string{"/app"}})
	if e != nil {
		t.Fatal(e)
	}
	dir := t.TempDir()
	for _, version := range []string{"one", "two"} {
		os.Mkdir(filepath.Join(dir, version), 0700)
		os.WriteFile(filepath.Join(dir, version, "token"), []byte(version), 0600)
	}
	os.Symlink("one", filepath.Join(dir, "..data"))
	os.Symlink("..data/token", filepath.Join(dir, "token"))
	c.config.TokenFile = filepath.Join(dir, "token")
	c.call(context.Background(), "POST", "/api/v1/pods", nil, nil)
	os.Symlink("two", filepath.Join(dir, "..next"))
	os.Rename(filepath.Join(dir, "..next"), filepath.Join(dir, "..data"))
	c.call(context.Background(), "POST", "/api/v1/pods", nil, nil)
	if strings.Join(seen, ",") != "Bearer one,Bearer two" {
		t.Fatalf("rotation/retry: %v", seen)
	}
	for _, bad := range []string{"", strings.Repeat("x", 16385), "bad\ntoken"} {
		os.WriteFile(filepath.Join(dir, "two", "token"), []byte(bad), 0600)
		if c.call(context.Background(), "POST", "/api/v1/pods", nil, nil) == nil {
			t.Fatal("invalid token accepted")
		}
	}
	os.Remove(filepath.Join(dir, "two", "token"))
	c.call(context.Background(), "GET", "/api/v1/pods", nil, nil)
	if len(seen) != 2 {
		t.Fatalf("invalid token dispatched: %v", seen)
	}
}
