package runtimewire

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestProgressGatewayHTTPPendingIsBoundAndTerminalTransportUnchanged(t *testing.T) {
	deadline := time.Now().Add(time.Minute)
	q := GatewayRequest{ProgressVersion: 1, Key: "key", Digest: "digest", Deadline: &deadline}
	calls := 0
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		p := GatewayProgress{Progress: Progress{Version: 1, State: Running, Deadline: *q.Deadline}, Result: GatewayResult{Key: q.Key, Digest: q.Digest}}
		if calls == 2 {
			p.Result.Key = "foreign"
		}
		if calls == 3 {
			p.Progress.State = Completed
			p.Result.Response = []byte(`{}`)
			p.Result.ResponseDigest = program.Digest(p.Result.Response)
		}
		_ = json.NewEncoder(w).Encode(p)
	}))
	defer h.Close()
	g := GatewayHTTP{URL: h.URL, HTTP: h.Client()}
	p, e := g.InvokeProgress(context.Background(), q)
	if e != nil || p.Progress.State != Running {
		t.Fatal(p, e)
	}
	if _, e = g.LookupProgress(context.Background(), q); e == nil {
		t.Fatal("pending foreign identity accepted")
	}
	p, e = g.LookupProgress(context.Background(), q)
	if e != nil || p.Progress.State != Completed {
		t.Fatal(p, e)
	}
	if _, e = g.Lookup(context.Background(), q); e == nil {
		t.Fatal("legacy accepted progress envelope")
	}
}
func TestProgressProfileSeparatesProvisioningAndChild(t *testing.T) {
	p := Pool{ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15}
	if !p.ProfileValid() || p.ExposureSeconds() != 105 {
		t.Fatal(p)
	}
	for _, p := range []Pool{{ProgressVersion: 1, ProvisionSeconds: 61, Seconds: 15}, {ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 16}, {Seconds: 15, ProvisionSeconds: 60}, {Seconds: 30}, {ProgressVersion: 2, Seconds: 1}} {
		if p.ProfileValid() {
			t.Fatal("invalid profile", p)
		}
	}
}

func TestProgressGatewayTransportUsesEarlierOperationDeadline(t *testing.T) {
	release := make(chan struct{})
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-release }))
	defer h.Close()
	defer close(release)
	deadline := time.Now().Add(30 * time.Millisecond)
	q := GatewayRequest{ProgressVersion: 1, Key: "k", Digest: "d", Deadline: &deadline}
	start := time.Now()
	_, err := (GatewayHTTP{URL: h.URL, HTTP: h.Client()}).InvokeProgress(context.Background(), q)
	if err == nil || time.Since(start) > time.Second {
		t.Fatal("transport overran original operation deadline", err, time.Since(start))
	}
}

func TestGatewayProgressPhaseValidation(t *testing.T) {
	deadline := time.Now().Add(time.Minute)
	q := GatewayRequest{ProgressVersion: 1, Key: "key", Digest: "digest", Deadline: &deadline}
	for _, phase := range []string{"", "gateway", "provisioning", "execution"} {
		p := GatewayProgress{Progress: Progress{Version: 1, State: Running, Phase: phase, Deadline: deadline}, Result: GatewayResult{Key: q.Key, Digest: q.Digest}}
		if phase == "execution" {
			p.Progress.StartedAt = deadline.Add(-15 * time.Second)
		}
		want := phase == "" || phase == "gateway"
		if err := p.Validate(q); (err == nil) != want {
			t.Fatalf("phase %q valid=%v, error=%v", phase, want, err)
		}
	}
	p := GatewayProgress{Progress: Progress{Version: 1, State: Running, Phase: "gateway", Deadline: deadline, StartedAt: time.Now()}, Result: GatewayResult{Key: q.Key, Digest: q.Digest}}
	if p.Validate(q) == nil {
		t.Fatal("gateway accepted unrelated execution start witness")
	}
}
