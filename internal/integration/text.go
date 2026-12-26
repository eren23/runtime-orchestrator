package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"io"
	"math"
	"strings"
	"time"
)

// The helpers in this file are the provider-neutral part of a text model
// transport. Each provider adapter uses them, so the rules cannot drift.

// TextInput accepts exactly {"input":"text"}.
func TextInput(q runtimewire.GatewayRequest) (string, error) {
	if q.ProgressVersion != 1 || q.Deadline == nil || q.Proposal.Validate() != nil || len(q.Proposal.Arguments) > 16384 {
		return "", core.ErrInvalid
	}
	// A single field avoids duplicate-key ambiguity and forbids provider overrides.
	d := json.NewDecoder(bytes.NewReader(q.Proposal.Arguments))
	token, e := d.Token()
	if e != nil || token != json.Delim('{') {
		return "", core.ErrInvalid
	}
	if !d.More() {
		return "", core.ErrInvalid
	}
	token, e = d.Token()
	if e != nil || token != "input" {
		return "", core.ErrInvalid
	}
	var text string
	if d.Decode(&text) != nil || strings.TrimSpace(text) == "" || d.More() {
		return "", core.ErrInvalid
	}
	token, e = d.Token()
	if e != nil || token != json.Delim('}') || d.Decode(new(any)) != io.EOF {
		return "", core.ErrInvalid
	}
	return text, nil
}

// Bound gives one observation at most five seconds. A useful observation also
// ends at the deadline of the request.
func Bound(ctx context.Context, q runtimewire.GatewayRequest, useful bool) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(5 * time.Second)
	if useful && q.Deadline != nil && q.Deadline.Before(deadline) {
		deadline = *q.Deadline
	}
	return context.WithDeadline(ctx, deadline)
}

// Accounting persistence may outlive caller cancellation, but never the
// original observation deadline. A lost write keeps uncertainty held.
func FinishContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(time.Second)
	if original, ok := ctx.Deadline(); ok && original.Before(deadline) {
		deadline = original
	}
	return context.WithDeadline(context.WithoutCancel(ctx), deadline)
}

// Observe maps a ledger operation to progress. Only a terminal operation has a result.
func Observe(q runtimewire.GatewayRequest, op Operation) runtimewire.GatewayProgress {
	p := runtimewire.GatewayProgress{Progress: runtimewire.Progress{Version: 1, State: runtimewire.Unknown, Phase: "gateway", Deadline: *q.Deadline}, Result: runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest}}
	if op.State == "terminal" {
		p.Progress.State = runtimewire.Completed
		p.Result = op.Result
	} else if op.ProviderID != "" {
		p.Progress.State = runtimewire.Running
	}
	return p
}

// Terminal builds the one terminal record of an operation and its bounded result.
func Terminal(q runtimewire.GatewayRequest, id, status, disposition, text string, u Usage) Operation {
	body, _ := json.Marshal(struct {
		Disposition string `json:"disposition"`
		Text        string `json:"text,omitempty"`
	}{disposition, text})
	if len(body) > 16384 {
		disposition = "output_too_large"
		body = []byte(`{"disposition":"output_too_large"}`)
	}
	return Operation{State: "terminal", ProviderID: id, Status: status, Disposition: disposition, Usage: u, Result: runtimewire.GatewayResult{Key: q.Key, Digest: q.Digest, Response: body, ResponseDigest: program.Digest(body), Usage: u.Budget()}}
}

// Charge sums count times rate (micro-USD per million) and rounds the sum up once.
func Charge(terms ...[2]int64) (int64, error) {
	var total int64
	for _, term := range terms {
		n, rate := term[0], term[1]
		if n < 0 || rate < 0 || rate != 0 && n > (math.MaxInt64-999999-total)/rate {
			return 0, core.ErrInvalid
		}
		total += n * rate
	}
	return (total + 999999) / 1000000, nil
}

// Reject ends an operation that owns a count but no generation. It releases the count.
func Reject(ctx context.Context, ledger Ledger, q runtimewire.GatewayRequest, digest, why string) (runtimewire.GatewayProgress, error) {
	terminal := Terminal(q, "", "rejected", why, "", Usage{})
	finish, stop := FinishContext(ctx)
	defer stop()
	if e := ledger.CompleteModel(finish, q, digest, terminal); e != nil {
		return Observe(q, Operation{}), e
	}
	return Observe(q, terminal), nil
}
