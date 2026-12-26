package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestClientBearerAndJSON(t *testing.T) {
	t.Setenv("ORCHESTRATOR_TOKEN", "private-token")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer private-token" || r.URL.RawQuery != "" || r.URL.Path != "/v1/experiments/run" {
			t.Error("incorrect request")
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"id":"run"}`))
	}))
	defer srv.Close()
	var out bytes.Buffer
	if e := run(context.Background(), []string{"get", "--api", srv.URL, "--id", "run"}, &out); e != nil || !strings.Contains(out.String(), `"run"`) {
		t.Fatal(out.String(), e)
	}
}
func TestRefuseInsecureDevBind(t *testing.T) {
	t.Setenv("ORCHESTRATOR_DEV_TOKEN", "secret")
	t.Setenv("ORCHESTRATOR_DEV_ORGANIZATION", "o")
	e := run(context.Background(), []string{"serve", "--development-auth", "--listen", "0.0.0.0:8080"}, os.Stdout)
	if e == nil || strings.Contains(e.Error(), "secret") {
		t.Fatal(e)
	}
}
func TestNoCredentialURLOrRedirect(t *testing.T) {
	for _, u := range []string{"http://user:secret@127.0.0.1:1", "http://127.0.0.1:1/?token=secret", "http://example.com"} {
		e := run(context.Background(), []string{"get", "--api", u, "--id", "r"}, &bytes.Buffer{})
		if e == nil || strings.Contains(e.Error(), "secret") {
			t.Fatal(e)
		}
	}
}

// The S3 artifact store is removed. Each role refuses --artifact-config before it opens a database.
func TestArtifactConfigRefused(t *testing.T) {
	for _, role := range []string{"serve", "worker", "migrate"} {
		e := run(context.Background(), []string{role, "--artifact-config", "/operator/artifacts.json", "--database-url", "postgres://127.0.0.1:1/none", "--timeout", "1s"}, &bytes.Buffer{})
		if e == nil || !strings.Contains(e.Error(), "artifact-config refused") {
			t.Fatal(role, e)
		}
	}
}
