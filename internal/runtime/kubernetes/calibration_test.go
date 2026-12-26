package kubernetes

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type lateBody struct{ deadline time.Time }

func TestLegacyCheckpointNeverBecomesOrdinary(t *testing.T) {
	for _, field := range []string{"Host", "GateRelease", "Stop"} {
		_, err := decode(runtimewire.Object{ProviderState: []byte(`{"Version":1,"` + field + `":{}}`)})
		if err == nil {
			t.Fatal("historical calibration checkpoint became ordinary", field)
		}
	}
	if _, err := decode(runtimewire.Object{ProviderState: []byte(`{"Version":1}`)}); err != nil {
		t.Fatal("ordinary checkpoint positive control failed", err)
	}
}

func (b lateBody) MarshalJSON() ([]byte, error) {
	time.Sleep(time.Until(b.deadline) + time.Millisecond)
	return []byte(`{"kind":"Sandbox"}`), nil
}
func TestCalibrationFinalSendAfterSerializationAndToken(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.Write([]byte(`{}`)) }))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "token")
	if e := os.WriteFile(path, []byte("rotated"), 0600); e != nil {
		t.Fatal(e)
	}
	c := &Client{config: Config{Endpoint: server.URL, TokenFile: path}, http: server.Client()}
	deadline := time.Now().Add(20 * time.Millisecond)
	ctx := runtimewire.WithAuthorityDeadline(context.Background(), deadline)
	if e := c.call(ctx, "POST", "/sandbox", lateBody{deadline}, nil); e == nil || calls != 0 {
		t.Fatal("expired after serialization dispatched", e, calls)
	}
	// A distinct surviving cleanup cap does not inherit expired useful authority.
	cleanup := runtimewire.WithAuthorityDeadline(context.Background(), time.Now().Add(time.Second))
	var out map[string]any
	if e := c.call(cleanup, "DELETE", "/sandbox", json.RawMessage(`{}`), &out); e != nil || calls != 1 {
		t.Fatal("bounded cleanup denied", e, calls)
	}
	expired := runtimewire.WithAuthorityDeadline(context.Background(), time.Now().Add(-time.Second))
	if e := c.call(expired, "DELETE", "/sandbox", nil, nil); e == nil || calls != 1 {
		t.Fatal("cleanup passed original scope end", e, calls)
	}
}
func TestCalibrationFinalSendAfterSaver(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls++; w.Write([]byte(`{}`)) }))
	defer server.Close()
	c := &Client{config: Config{Endpoint: server.URL, Namespace: "work", Token: "rotated"}, http: server.Client()}
	deadline := time.Now().Add(20 * time.Millisecond)
	p := runtimewire.Placement{Binding: runtimewire.Binding{Organization: "org", Run: "run", Agent: "agent", Attempt: strings.Repeat("a", 64)}, Pool: runtimewire.Pool{Image: "example/app@sha256:" + strings.Repeat("b", 64), CPU: 100, Memory: 64 << 20, ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15, Maximum: core.Budget{Micros: 10}}, InputDigest: strings.Repeat("c", 64), Credential: []byte(strings.Repeat("k", 32)), Deadline: time.Now().Add(time.Minute)}
	saves := 0
	_, e := c.Progress(runtimewire.WithAuthorityDeadline(context.Background(), deadline), p, runtimewire.Object{}, func(runtimewire.Object) error {
		saves++
		time.Sleep(time.Until(deadline) + time.Millisecond)
		return nil
	})
	if e == nil || calls != 0 || saves != 1 {
		t.Fatal("saver crossed original bound", e, calls, saves)
	}
}

// Fault: select removed pod policy version two in an otherwise valid config.
// Witness: New accepts the identical version-one config, then rejects version two.
// Verdict: the unsupported profile cannot acquire an ordinary Kubernetes client.
func TestProfileTwoIsUnsupported(t *testing.T) {
	cert, key := ca(t)
	cfg := Config{Endpoint: "https://kubernetes.invalid", Namespace: "workloads", Token: "fixture-only", CA: cert, RunnerCA: cert, RunnerCAKey: key, RuntimeClass: "gvisor", Architecture: "amd64", Isolation: "gvisor", Recovery: "none", Argv: []string{"/app"}, PodPolicyVersion: 1}
	if client, err := New(cfg); err != nil || client == nil {
		t.Fatal("version one positive control", client, err)
	}
	cfg.PodPolicyVersion = 2
	if client, err := New(cfg); !errors.Is(err, core.ErrInvalid) || client != nil {
		t.Fatal("removed profile two was accepted", client, err)
	}
}
