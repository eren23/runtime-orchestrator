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

type GatewayProgress struct {
	Progress Progress
	Result   GatewayResult
}
type GatewayProgressTransport interface {
	InvokeProgress(context.Context, GatewayRequest) (GatewayProgress, error)
	LookupProgress(context.Context, GatewayRequest) (GatewayProgress, error)
}

func (g GatewayHTTP) InvokeProgress(ctx context.Context, q GatewayRequest) (GatewayProgress, error) {
	return g.callProgress(ctx, "Invoke", q)
}
func (g GatewayHTTP) LookupProgress(ctx context.Context, q GatewayRequest) (GatewayProgress, error) {
	return g.callProgress(ctx, "Lookup", q)
}
func (g GatewayHTTP) callProgress(ctx context.Context, op string, q GatewayRequest) (GatewayProgress, error) {
	var out GatewayProgress
	if q.ProgressVersion != 1 || q.Deadline == nil {
		return out, core.ErrInvalid
	}
	raw, err := json.Marshal(q)
	if err != nil || len(raw) > 65536 {
		return out, core.ErrInvalid
	}
	deadline := time.Now().Add(5 * time.Second)
	if op == "Invoke" && q.Deadline.Before(deadline) {
		deadline = *q.Deadline // A lookup can also come after the deadline.
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, "POST", g.URL+"/v2/"+op, bytes.NewReader(raw))
	if err != nil {
		return out, err
	}
	req.Header.Set("Authorization", "Bearer "+g.Credential)
	req.Header.Set("Content-Type", "application/json")
	client := g.HTTP
	if client == nil {
		client = &http.Client{}
	}
	copy := *client
	if copy.Timeout <= 0 || copy.Timeout > 5*time.Second {
		copy.Timeout = 5 * time.Second
	}
	copy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	res, err := copy.Do(req)
	if err != nil {
		return out, ErrUnknown
	}
	defer res.Body.Close()
	raw, err = io.ReadAll(io.LimitReader(res.Body, 65537))
	if err != nil || len(raw) > 65536 || res.StatusCode != 200 || json.Unmarshal(raw, &out) != nil {
		return out, ErrUnknown
	}
	if err = out.Validate(q); err != nil {
		return out, err
	}
	return out, nil
}
func (p GatewayProgress) Validate(q GatewayRequest) error {
	// Early v1 responses omitted the phase. That omission is compatible only
	// with gateway progression; OCI phases/start witnesses are never valid here.
	if (p.Progress.Phase != "" && p.Progress.Phase != "gateway") || !p.Progress.StartedAt.IsZero() {
		return core.ErrConflict
	}
	if q.ProgressVersion != 1 || q.Deadline == nil || p.Progress.Validate() != nil || p.Result.Key != q.Key || p.Result.Digest != q.Digest || !p.Progress.Deadline.Equal(*q.Deadline) {
		return core.ErrConflict
	}
	if p.Progress.State == Completed && (len(p.Result.Response) > 16384 || !json.Valid(p.Result.Response) || program.Digest(p.Result.Response) != p.Result.ResponseDigest) {
		return core.ErrInvalid
	}
	return nil
}
