package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// Intent: an oversized lookup cannot settle a lost reply or release its hold.
// Fault: a valid generation record followed by more than one MiB of padding.
// Witness: maintenance after the deadline, SQL and the request record.
// Verdict: unknown, no charge, and the full hold stays.
func TestOpenRouterLookupRefusesBodyAboveOneMebibyte(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	q := modelRequest(t, s)
	body := `{"data":{"id":"gen-1","total_cost":0.000312,"native_tokens_prompt":100,"native_tokens_completion":20,"native_tokens_reasoning":null,"cancelled":false,"finish_reason":"stop","model":"qwen/qwen3.8-27b","provider_name":"Novita"}}`
	f := &routerHTTP{cut: true, lookup: body + strings.Repeat(" ", 1<<20)}
	a := routerAdapter(t, s, f)
	q = routerDeadline(t, s, q, 600*time.Millisecond)
	if p, e := a.InvokeProgress(ctx, q); e != nil || p.Progress.State != runtimewire.Running {
		t.Fatal(p, e)
	}
	if w := routerWitness(t, s); w.State != "dispatched" || w.ProviderID != "gen-1" || w.HeldMicros != 3890 || w.Used != 0 {
		t.Fatalf("before lookup: %+v", w)
	}
	time.Sleep(time.Until(*q.Deadline) + 50*time.Millisecond)
	e := s.DrainModelAccounting(ctx)
	w := routerWitness(t, s)
	if !errors.Is(e, runtimewire.ErrUnknown) || w.State != "dispatched" || w.ProviderID != "gen-1" || w.HeldMicros != 3890 || w.Used != 0 {
		t.Fatal(e, fmt.Sprintf("%+v", w))
	}
	if f.seen() != "POST /api/v1/chat/completions,GET /api/v1/generation?id=gen-1" {
		t.Fatal(f.seen())
	}
}
