package runtimewire

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"io"
	"net/http"
	"time"
)

type DiscoveryRequest struct {
	Binding Binding
	Digest  string
}

func (c Client) Discover(ctx context.Context, b Binding, digest string) (Binding, error) {
	return c.identify(ctx, "Discover", b, digest)
}

// Bind gives an idle pool runner the binding and the input digest of one attempt. The runner keeps the first
// binding. The same Bind again gets the same reply, and another binding gets a conflict.
func (c Client) Bind(ctx context.Context, b Binding, digest string) (Binding, error) {
	return c.identify(ctx, "Bind", b, digest)
}

func (c Client) identify(ctx context.Context, op string, b Binding, digest string) (Binding, error) {
	var out DiscoveryRequest
	body, _ := json.Marshal(DiscoveryRequest{b, digest})
	q, e := http.NewRequestWithContext(ctx, "POST", c.URL+"/v1/"+op, bytes.NewReader(body))
	if e != nil {
		return out.Binding, core.ErrInvalid
	}
	expiry := time.Now().Add(30 * time.Second).UTC().Format(time.RFC3339Nano)
	q.Header.Set("Authorization", "Attempt "+Signature(c.Key, op, body, expiry))
	q.Header.Set("X-Attempt-Expires", expiry)
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	cp := *client
	cp.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	if cp.Timeout <= 0 || cp.Timeout > 5*time.Second {
		cp.Timeout = 5 * time.Second
	}
	ctx, cancel := BoundAuthorityContext(ctx, time.Time{})
	defer cancel()
	q = q.WithContext(ctx)
	if !FinalSendAllowed(ctx, time.Time{}) {
		return out.Binding, core.ErrDenied
	}
	res, e := cp.Do(q)
	if e != nil {
		return out.Binding, ErrUnknown
	}
	defer res.Body.Close()
	// A 409 to Bind: the runner has the binding of another attempt. Discover keeps the answer of main (unknown).
	if res.StatusCode == 409 && op == "Bind" {
		return Binding{}, core.ErrConflict
	}
	raw, e := io.ReadAll(io.LimitReader(res.Body, 4097))
	if e != nil || len(raw) > 4096 || res.StatusCode != 200 || json.Unmarshal(raw, &out) != nil {
		return Binding{}, ErrUnknown
	}
	actual := out.Binding
	actual.Incarnation = ""
	actual.BootID = ""
	b.Incarnation = ""
	b.BootID = ""
	if actual != b || out.Binding.Incarnation == "" || out.Digest != digest {
		return Binding{}, core.ErrConflict
	}
	return out.Binding, nil
}
