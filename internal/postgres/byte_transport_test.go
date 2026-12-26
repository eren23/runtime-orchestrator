package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/httpapi"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"go.temporal.io/sdk/worker"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type lostDecisionReply struct {
	*Store
	mu   sync.Mutex
	lost bool
}

func (s *lostDecisionReply) RecordDecision(ctx context.Context, in program.Input, out program.Output) (program.Output, error) {
	recorded, e := s.Store.RecordDecision(ctx, in, out)
	if e != nil {
		return recorded, e
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.lost && in.AgentID == "a" {
		s.lost = true
		return recorded, errors.New("injected lost committed decision reply")
	}
	return recorded, nil
}
func TestRealPublicBytesPreservedThroughTemporalAndMessages(t *testing.T) {
	s, _, ctx, tc := activationServices(t)
	auth := httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{"owner": {OrganizationID: "o", Subject: "owner", Role: httpapi.Admin}})
	server := httptest.NewServer(httpapi.NewHandler(s, auth))
	defer server.Close()
	request := func(method, path, body string, want int, out any) {
		t.Helper()
		r, e := http.NewRequestWithContext(ctx, method, server.URL+path, bytes.NewBufferString(body))
		if e != nil {
			t.Fatal(e)
		}
		r.Header.Set("Authorization", "Bearer owner")
		res, e := server.Client().Do(r)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		b, e := io.ReadAll(res.Body)
		if e != nil {
			t.Fatal(e)
		}
		if res.StatusCode != want {
			t.Fatalf("%s %s status=%d body=%s", method, path, res.StatusCode, b)
		}
		if out != nil {
			if e = json.Unmarshal(b, out); e != nil {
				t.Fatal(e)
			}
		}
	}
	base := "/v1/experiments/bytes"
	request("POST", "/v1/experiments", `{"id":"bytes","budget":{"tokens":0,"micros":0}}`, 201, nil)
	for _, id := range []string{"a", "b"} {
		actions := `[{"kind":"message","recipient":"b","from_event":true},{"kind":"finish"}]`
		if id == "b" {
			actions = `[{"kind":"artifact","from_event":true,"media_type":"application/json"},{"kind":"finish"}]`
		}
		request("POST", base+"/agents", `{"version":1,"operation_id":"`+id+`","idempotency_key":"`+id+`","expected_revision":1,"agent_id":"`+id+`","program":{"version":"scripted/v1","copy_event":true,"actions":`+actions+`},"initial_state":{ "initial" : "<>&" }}`, 202, nil)
	}
	const data = `{ "value" : "<>&", "nested" : [ 1, 2 ] }`
	body := `{"version":1,"event_id":"start","expected_revision":1,"kind":"input","data":` + data + `}`
	var first, again execution.Receipt
	request("POST", base+"/agents/a/events", body, 202, &first)
	request("POST", base+"/agents/a/events", body, 202, &again)
	if first != again {
		t.Fatal(first, again)
	}
	fault := &lostDecisionReply{Store: s}
	w := newSchedulingTestWorker(tc, s.cell, worker.Options{})
	execution.Register(w, &execution.Activities{Store: fault})
	if e := w.Start(); e != nil {
		t.Fatal(e)
	}
	defer w.Stop()
	k := core.Scope{OrganizationID: "o", ExperimentID: "bytes"}
	d := execution.Dispatcher{Store: s, Client: tc, CellID: s.cell, RoutingGeneration: 1, Owner: "bytes", Lease: 3 * time.Second}
	for _, id := range []string{"a", "b"} {
		a := execution.Activation{SchedulingVersion: 1, Scope: k, AgentID: id, Generation: 1, CellID: s.cell, RoutingGeneration: 1}
		a.Seal()
		if e := d.Once(ctx); e != nil {
			t.Fatal(e)
		}
		if e := tc.GetWorkflow(ctx, a.ID(), "").Get(ctx, nil); e != nil {
			t.Fatal("valid accepted JSON failed execution", e)
		}
	}
	fault.mu.Lock()
	lost := fault.lost
	fault.mu.Unlock()
	if !lost {
		t.Fatal("decision reply-loss fault not reached")
	}
	for _, id := range []string{"a", "b"} {
		g, e := s.Agent(ctx, k, id)
		if e != nil || g.Cursor != 1 || !bytes.Equal(g.State, []byte(data)) {
			t.Fatal("stored state bytes changed", id, string(g.State), e)
		}
	}
	actions, e := s.Actions(ctx, k, "b", 0, 10)
	if e != nil || len(actions) != 2 {
		t.Fatal(actions, e)
	}
	var artifact execution.Artifact
	request("GET", base+"/artifacts/"+actions[0].ID, "", 200, &artifact)
	if !bytes.Equal(artifact.Content, []byte(data)) || artifact.Digest != program.Digest([]byte(data)) {
		t.Fatal("artifact bytes changed", string(artifact.Content), artifact.Digest)
	}
	request("POST", base+"/agents/a/events", body, 202, &again)
	if again != first {
		t.Fatal(first, again)
	}
	request("POST", base+"/agents/a/events", `{"version":1,"event_id":"start","expected_revision":1,"kind":"input","data":{"value":"<>&","nested":[1,2]}}`, 409, nil)
	var decisions, inputs int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&decisions); e != nil || decisions != 2 {
		t.Fatal(decisions, e)
	}
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&inputs); e != nil || inputs != 1 {
		t.Fatal(inputs, e)
	}
	t.Logf("byte-preserving public witness: %d bytes sha256=%s; lost decision reply replayed; two decisions/one recipient input", len(data), artifact.Digest)
}

func TestActionPayloadPreservesMessageBytesAndReadsLegacy(t *testing.T) {
	original := json.RawMessage(`{ "message" : "<>&" }`)
	a := program.Action{ID: "action", Kind: "message", Recipient: "b", Message: original}
	decoded, e := decodeAction(actionBytes(a))
	if e != nil || !bytes.Equal(decoded.Message, original) {
		t.Fatal(decoded, e)
	}
	legacy := []byte(`{"ID":"old","Kind":"message","Recipient":"b","Message":{"old":true}}`)
	decoded, e = decodeAction(legacy)
	if e != nil || string(decoded.Message) != `{"old":true}` {
		t.Fatal(decoded, e)
	}
}
