package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestClientPreservesIntegerLiability(t *testing.T) {
	t.Setenv("ORCHESTRATOR_TOKEN", "private-token")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"revision":9007199254740993,"reserved":{"micros":9223372036854775807}}`))
	}))
	defer s.Close()
	var out bytes.Buffer
	if e := run(context.Background(), []string{"get", "--api", s.URL, "--id", "r"}, &out); e != nil {
		t.Fatal(e)
	}
	if !strings.Contains(out.String(), `9007199254740993`) || !strings.Contains(out.String(), `9223372036854775807`) {
		t.Fatal("rounded authoritative numbers", out.String())
	}
}

func TestCLIInspectionUsesMetadataView(t *testing.T) {
	t.Setenv("ORCHESTRATOR_TOKEN", "private-token")
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/experiments/r/agents/a/decisions" || r.URL.Query().Get("view") != "metadata" || r.URL.Query().Get("limit") != "12" {
			t.Errorf("wrong bounded view %s", r.URL)
		}
		w.Write([]byte(`{"decisions":[],"next_cursor":""}`))
	}))
	defer s.Close()
	var out bytes.Buffer
	if e := run(context.Background(), []string{"inspect", "--api", s.URL, "--id", "r", "--agent", "a", "--kind", "decisions", "--limit", "12"}, &out); e != nil {
		t.Fatal(e)
	}
}
