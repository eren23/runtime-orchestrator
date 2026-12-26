package runtimewire

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"io"
	"net/http"
	"time"
)

// GatewayHTTP is an operator-bound endpoint, never a user-selected URL proxy.
// Credentials stay on the controller. No automatic Invoke retry is performed.
type GatewayHTTP struct {
	URL, Credential string
	HTTP            *http.Client
}

func (g GatewayHTTP) Invoke(ctx context.Context, q GatewayRequest) (GatewayResult, error) {
	return g.call(ctx, "Invoke", q)
}
func (g GatewayHTTP) Lookup(ctx context.Context, q GatewayRequest) (GatewayResult, error) {
	return g.call(ctx, "Lookup", q)
}
func (g GatewayHTTP) call(ctx context.Context, op string, q GatewayRequest) (GatewayResult, error) {
	var out GatewayResult
	b, e := json.Marshal(q)
	if e != nil || len(b) > 65536 {
		return out, core.ErrInvalid
	}
	req, e := http.NewRequestWithContext(ctx, "POST", g.URL+"/"+op, bytes.NewReader(b))
	if e != nil {
		return out, e
	}
	req.Header.Set("Authorization", "Bearer "+g.Credential)
	req.Header.Set("Content-Type", "application/json")
	client := g.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	copy := *client
	if copy.Timeout <= 0 || copy.Timeout > 5*time.Second {
		copy.Timeout = 5 * time.Second
	}
	copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, e := copy.Do(req)
	if e != nil {
		return out, ErrUnknown
	}
	defer res.Body.Close()
	b, e = io.ReadAll(io.LimitReader(res.Body, 65537))
	if e != nil || len(b) > 65536 || res.StatusCode != 200 || json.Unmarshal(b, &out) != nil {
		return out, ErrUnknown
	}
	if out.Key != q.Key || out.Digest != q.Digest || program.Digest(out.Response) != out.ResponseDigest {
		return out, core.ErrConflict
	}
	return out, nil
}
