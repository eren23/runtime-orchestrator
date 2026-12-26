package runtimewire

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type observedTransport struct {
	calls    int
	deadline time.Time
	body     string
}

func (o *observedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	o.calls++
	o.deadline, _ = r.Context().Deadline()
	body := o.body
	if body == "" {
		body = `{}`
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: http.Header{}}, nil
}
func TestCalibrationRunnerFinalSendUsesPhaseAndCallerCutoffs(t *testing.T) {
	for _, bound := range []string{"original", "phase", "caller"} {
		t.Run(bound, func(t *testing.T) {
			wire := new(observedTransport)
			c := Client{URL: "https://local.invalid", HTTP: &http.Client{Transport: wire}}
			d := time.Now().Add(time.Second)
			phase := d
			ctx := context.Background()
			if bound == "original" {
				d = time.Now().Add(-time.Second)
			}
			if bound == "phase" {
				phase = time.Now().Add(-time.Second)
			}
			if bound == "caller" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer cancel()
			}
			ctx = WithAuthorityDeadline(ctx, d)
			if _, e := c.Call(ctx, "Execute", ExecuteRequest{Deadline: phase}); e == nil || wire.calls != 0 {
				t.Fatal("runner sent after original bound", e, wire.calls)
			}
		})
	}
}

func TestCalibrationRequestDeadlineClipsTransport(t *testing.T) {
	wire := new(observedTransport)
	c := Client{URL: "https://local.invalid", HTTP: &http.Client{Transport: wire}}
	original := time.Now().Add(3 * time.Second)
	phase := original.Add(-time.Second)
	_, _ = c.Call(WithAuthorityDeadline(context.Background(), original), "Execute", ExecuteRequest{Deadline: phase})
	if wire.calls != 1 || !wire.deadline.Equal(phase) {
		t.Fatal("HTTP lifetime extended past original phase", wire.calls, wire.deadline, phase)
	}
}

func TestDiscoveryPreservesAuthorityAndOrdinaryTransport(t *testing.T) {
	for _, bound := range []string{"expired-original", "expired-phase", "expired-caller", "live-original", "live-phase", "live-caller", "ordinary"} {
		t.Run(bound, func(t *testing.T) {
			b := Binding{Attempt: strings.Repeat("a", 64), Incarnation: "original", BootID: "boot"}
			raw, _ := json.Marshal(DiscoveryRequest{Binding: b, Digest: "digest"})
			wire := &observedTransport{body: string(raw)}
			c := Client{URL: "https://local.invalid", Key: []byte(strings.Repeat("k", 32)), HTTP: &http.Client{Transport: wire}}
			ctx := context.Background()
			d := time.Now().Add(2 * time.Second)
			if strings.HasPrefix(bound, "expired") {
				d = time.Now().Add(-time.Second)
			}
			if bound != "ordinary" {
				ctx = WithAuthorityDeadline(ctx, time.Now().Add(4*time.Second))
				if strings.HasSuffix(bound, "caller") {
					var cancel context.CancelFunc
					ctx, cancel = context.WithDeadline(ctx, d)
					defer cancel()
				} else {
					// An earlier phase remains the minimum even when a later original
					// placement/native marker is applied by another consumer.
					ctx = WithAuthorityDeadline(ctx, d)
					ctx = WithAuthorityDeadline(ctx, time.Now().Add(3*time.Second))
				}
			}
			got, e := c.Discover(ctx, b, "digest")
			if strings.HasPrefix(bound, "expired") {
				if e == nil || wire.calls != 0 {
					t.Fatal("discovery sent after original cutoff", e, wire.calls)
				}
				return
			}
			if e != nil || got != b || wire.calls != 1 {
				t.Fatal("surviving discovery denied", e, got, wire.calls)
			}
			if bound != "ordinary" && !wire.deadline.Equal(d) {
				t.Fatal("discovery lifetime extended beyond original minimum", wire.deadline, d)
			}
		})
	}
}
