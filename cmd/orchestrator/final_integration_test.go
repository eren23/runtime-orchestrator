package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestFinalClientCommittedServerErrorRetainsIdentity(t *testing.T) {
	t.Setenv("ORCHESTRATOR_TOKEN", "synthetic")
	var calls [][]byte
	committed := map[string]string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			if strings.Contains(r.URL.Path, "/operations/") {
				io.WriteString(w, `{"operation_id":"stable","revision":2,"state":"accepted"}`)
			} else {
				w.WriteHeader(503)
			}
			return
		}
		b, _ := io.ReadAll(r.Body)
		var c map[string]interface{}
		json.Unmarshal(b, &c)
		op := c["operation_id"].(string)
		if op == "denied" {
			w.WriteHeader(403)
			return
		}
		calls = append(calls, b)
		if old, ok := committed[op]; ok && old != string(b) {
			t.Error("same ID changed bytes")
		}
		committed[op] = string(b)
		if len(calls) == 1 {
			w.WriteHeader(503)
			io.WriteString(w, `{"error":{"message":"CREDENTIAL"}}`)
			return
		}
		io.WriteString(w, `{"operation_id":"stable","revision":2,"state":"accepted"}`)
	}))
	defer server.Close()
	c := config{api: server.URL, timeout: time.Second}
	p := requestFlags{id: "r", operation: "stable", key: "key", kind: "cancel", revision: 1, payload: `{ "note":"<>&" }`}
	var out bytes.Buffer
	e := apiCall(context.Background(), c, "command", p, &out)
	if e == nil || !strings.Contains(e.Error(), "outcome unknown") || !strings.Contains(e.Error(), "stable") || strings.Contains(e.Error(), "rejected") || strings.Contains(e.Error(), "CREDENTIAL") {
		t.Errorf("ambiguous mutation diagnostic: %v", e)
	}
	if e = apiCall(context.Background(), c, "get", p, &out); e != nil {
		t.Fatal(e)
	}
	if e = apiCall(context.Background(), c, "command", p, &out); e != nil {
		t.Fatal(e)
	}
	if len(committed) != 1 || len(calls) != 2 || !bytes.Equal(calls[0], calls[1]) {
		t.Fatal("identity/bytes/replay count changed")
	}
	p.operation = "denied"
	e = apiCall(context.Background(), c, "command", p, &out)
	if e == nil || !strings.Contains(e.Error(), "rejected") || strings.Contains(e.Error(), "unknown") {
		t.Fatal("definite control", e)
	}
	p.operation = ""
	e = apiCall(context.Background(), c, "get", p, &out)
	if e == nil || strings.Contains(e.Error(), "unknown") || strings.Contains(e.Error(), "rejected") {
		t.Fatal("read control", e)
	}
}

func TestFinalTemporalWarningsBoundedAndSanitized(t *testing.T) {
	var b bytes.Buffer
	old := log.Writer()
	log.SetOutput(&b)
	defer log.SetOutput(old)
	l := quietLogger{}
	l.Debug("SECRET-debug")
	l.Info("SECRET-info")
	l.Warn("Failed to poll for task.", "Error", "SECRET-credential", "SECRET-key", "SECRET-value")
	l.Error("Workflow task processing panic.", "payload", strings.Repeat("SECRET", 100000))
	l.Warn("arbitrary SECRET message", strings.Repeat("SECRET-key", 10000), "SECRET-value")
	got := b.String()
	if !strings.Contains(got, "warning") || !strings.Contains(got, "error") || !strings.Contains(got, "poll_failure") || !strings.Contains(got, "workflow_failure") {
		t.Errorf("actionable warnings/errors suppressed: %q", got)
	}
	if strings.Contains(got, "SECRET") || len(got) > 1024 || strings.Count(got, "\n") != 3 {
		t.Fatalf("unbounded/unsafe diagnostics: length=%d", len(got))
	}
}
