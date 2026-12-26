package runtimewire

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGatewayHTTPPreservesExactArgsAndRefusesUnreconciledReply(t *testing.T) {
	calls := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var q GatewayRequest
		if json.NewDecoder(r.Body).Decode(&q) != nil || string(q.Proposal.Arguments) != ` {"n":9007199254740993} ` || r.Header.Get("Authorization") != "Bearer scoped" {
			t.Error("invalid gateway envelope")
		}
		if r.URL.Path == "/Invoke" {
			calls++
			http.Error(w, "lost", 503)
			return
		}
		json.NewEncoder(w).Encode(GatewayResult{Key: q.Key, Digest: q.Digest, Response: []byte(`{"answer":42}`), ResponseDigest: program.Digest([]byte(`{"answer":42}`))})
	}))
	defer s.Close()
	c := GatewayHTTP{URL: s.URL, HTTP: s.Client(), Credential: "scoped"}
	q := GatewayRequest{Key: "key", Digest: "digest", Proposal: program.Gateway{Arguments: []byte(` {"n":9007199254740993} `)}}
	if _, e := c.Invoke(context.Background(), q); e == nil {
		t.Fatal("lost reply treated as success")
	}
	out, e := c.Lookup(context.Background(), q)
	if e != nil || string(out.Response) != `{"answer":42}` || calls != 1 {
		t.Fatal(out, e, calls)
	}
}
