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
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func inputHTTP(t *testing.T, s *Store) func(string, string, string, any) (int, []byte) {
	t.Helper()
	server := httptest.NewServer(httpapi.NewHandler(s, httpapi.NewDevelopmentAuthenticator(map[string]httpapi.Principal{
		"writer":  {OrganizationID: "o", Subject: "authenticated-uploader", Role: httpapi.Operator},
		"reader":  {OrganizationID: "o", Subject: "r", Role: httpapi.Reader},
		"foreign": {OrganizationID: "foreign", Subject: "f", Role: httpapi.Operator},
	})))
	t.Cleanup(server.Close)
	return func(method, path, token string, body any) (int, []byte) {
		raw, _ := json.Marshal(body)
		if exact, ok := body.([]byte); ok {
			raw = exact
		}
		req, e := http.NewRequest(method, server.URL+"/v1/experiments/r/"+path, bytes.NewReader(raw))
		if e != nil {
			t.Fatal(e)
		}
		req.Header.Set("Authorization", "Bearer "+token)
		res, e := server.Client().Do(req)
		if e != nil {
			t.Fatal(e)
		}
		defer res.Body.Close()
		b, e := io.ReadAll(res.Body)
		if e != nil {
			t.Fatal(e)
		}
		return res.StatusCode, b
	}
}

func TestInputSharedQuotaAndReplay(t *testing.T) {
	s, url := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	l := testArtifactLimits()
	l.Bytes = 13
	l.TenantBytes = 13
	l.RunBytes = 13
	if err := s.ConfigureArtifactLimits(ctx, &l); err != nil {
		t.Fatal(err)
	}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	req := inputHTTP(t, s)
	body := inputBody("upload", []byte(`{"answer":42}`))
	code, b := req("POST", "artifacts", "writer", body)
	var status execution.InputStatus
	if code != 202 || json.Unmarshal(b, &status) != nil || status.Publication != "ready" {
		t.Fatal(code, string(b))
	}
	first := status.Receipt
	registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", Content: []byte("1"), MediaType: "text/plain"}}})
	if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, activationFor(k, "a", 1))
	if e != nil {
		t.Fatal(e)
	}
	out, e := (program.Scripted{}).Step(ctx, n.Input)
	if e != nil {
		t.Fatal(e)
	}
	for i := range out.Actions {
		out.Actions[i].ID = program.ActionID(n.Input.DecisionID, i)
	}
	if _, e = s.RecordDecision(ctx, n.Input, out); !errors.Is(e, core.ErrExhausted) {
		t.Fatal("output bypassed input quota", e)
	}
	var journal int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions`).Scan(&journal); e != nil || journal != 0 {
		t.Fatal("uncharged journal persisted", journal, e)
	}
	other, e := Open(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, other)
	defer other.Close()
	if err := other.ConfigureArtifactLimits(ctx, &l); err != nil {
		t.Fatal(err)
	}
	req = inputHTTP(t, other)
	code, b = req("POST", "artifacts", "writer", body)
	if code != 202 || json.Unmarshal(b, &status) != nil || status.Publication != "ready" || status.Receipt != first {
		t.Fatal(code, string(b))
	}
	if code, _ = req("GET", "artifacts/"+status.Ref.ID, "reader", nil); code != 200 {
		t.Fatal(code)
	}
	var requestBytes int
	if e = s.pool.QueryRow(ctx, `SELECT octet_length(request) FROM input_ingests`).Scan(&requestBytes); e != nil || requestBytes > 131072 {
		t.Fatal("unbounded input request", requestBytes, e)
	}
}

func TestInputCannotBypassOutputQuota(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	l := testArtifactLimits()
	l.Bytes = 13
	l.TenantBytes = 13
	l.RunBytes = 13
	if err := s.ConfigureArtifactLimits(ctx, &l); err != nil {
		t.Fatal(err)
	}
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	a := artifactSetup(t, s, k, "a")
	if _, e := s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	req := inputHTTP(t, s)
	code, b := req("POST", "artifacts", "writer", inputBody("over", []byte("1")))
	if code != 429 {
		t.Fatal("input bypassed output quota", code, string(b))
	}
}

func TestInputQuotaIncludesPendingLocalOutput(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	artifactSetup(t, s, k, "a") // committed proposal and journal, no publication yet
	l := testArtifactLimits()
	l.Bytes = 13
	l.TenantBytes = 13
	l.RunBytes = 13
	if err := s.ConfigureArtifactLimits(ctx, &l); err != nil {
		t.Fatal(err)
	}
	req := inputHTTP(t, s)
	code, b := req("POST", "artifacts", "writer", inputBody("over", []byte("1")))
	if code != 429 {
		t.Fatal("pending local bytes bypassed shared quota", code, string(b))
	}
}
func inputBody(op string, content []byte) map[string]any {
	return map[string]any{"version": 1, "operation_id": op, "idempotency_key": op, "expected_revision": 1, "media_type": "text/plain", "size": len(content), "sha256": program.Digest(content), "content": content}
}
func TestInputHTTPAuthenticatedImmutableUpload(t *testing.T) {
	s, url := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	req := inputHTTP(t, s)
	body := inputBody("upload", []byte("  synthetic π 9007199254740993\n"))
	code, raw := req("POST", "artifacts", "writer", body)
	if code != 202 {
		t.Fatalf("authenticated ingest: %d %s", code, raw)
	}
	var accepted struct {
		Receipt     json.RawMessage `json:"receipt"`
		Publication string          `json:"publication"`
		Ref         struct {
			ID string `json:"artifact_id"`
		} `json:"ref"`
	}
	if e := json.Unmarshal(raw, &accepted); e != nil || accepted.Ref.ID == "" || accepted.Publication != "ready" {
		t.Fatal(string(raw), e)
	}
	code, read := req("GET", "artifacts/"+accepted.Ref.ID, "reader", nil)
	var artifact struct {
		Content []byte `json:"content"`
	}
	if json.Unmarshal(read, &artifact) != nil || code != 200 || !bytes.Equal(artifact.Content, body["content"].([]byte)) {
		t.Fatal(code, string(read))
	}
	for _, token := range []string{"reader", "foreign"} {
		code, b := req("POST", "artifacts", token, inputBody("other", []byte("x")))
		if code != 403 && code != 404 {
			t.Fatal(token, code, string(b))
		}
	}
	if code, _ = req("GET", "artifacts/"+accepted.Ref.ID, "foreign", nil); code != 404 {
		t.Fatal("foreign read", code)
	}
	other, e := Open(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, other)
	defer other.Close()
	retry := inputHTTP(t, other)
	if _, e = s.pool.Exec(ctx, `UPDATE experiments SET revision=2`); e != nil {
		t.Fatal(e)
	}
	code, again := retry("POST", "artifacts", "writer", body)
	if code != 202 || !bytes.Equal(raw, again) {
		t.Fatal("lost reply/restart changed acceptance", code, string(again))
	}
	changed := inputBody("upload", []byte("changed"))
	if code, _ = retry("POST", "artifacts", "writer", changed); code != 409 {
		t.Fatal("identity reused", code)
	}
	changed = inputBody("different", []byte("changed"))
	changed["idempotency_key"] = "upload"
	if code, _ = retry("POST", "artifacts", "writer", changed); code != 409 {
		t.Fatal("idempotency reused", code)
	}
	if code, _ = retry("POST", "artifacts", "writer", inputBody("stale", []byte("x"))); code != 409 {
		t.Fatal("stale", code)
	}
	body = inputBody("proxy", []byte("x"))
	body["url"] = "http://127.0.0.1/private"
	if code, _ = req("POST", "artifacts", "writer", body); code != 400 {
		t.Fatal("URL proxy accepted", code)
	}
	body = inputBody("large", bytes.Repeat([]byte("x"), 65537))
	if code, _ = req("POST", "artifacts", "writer", body); code != 400 {
		t.Fatal("decoded bound", code)
	}
	valid, _ := json.Marshal(inputBody("encoded", []byte("x")))
	if code, _ = req("POST", "artifacts", "writer", append(valid, bytes.Repeat([]byte(" "), 131072)...)); code != 400 {
		t.Fatal("encoded bound", code)
	}
	body = inputBody("tampered", []byte("x"))
	body["sha256"] = program.Digest([]byte("y"))
	if code, _ = req("POST", "artifacts", "writer", body); code != 400 {
		t.Fatal("digest mismatch", code)
	}
	body = inputBody("tampered", []byte("x"))
	body["size"] = 2
	if code, _ = req("POST", "artifacts", "writer", body); code != 400 {
		t.Fatal("size mismatch", code)
	}
	body = inputBody("archive", []byte("PK\x03\x04archive"))
	if code, _ = req("POST", "artifacts", "writer", body); code != 400 {
		t.Fatal("archive ingress", code)
	}
	var uploader string
	var fake int
	if e = s.pool.QueryRow(ctx, `SELECT uploader FROM input_ingests`).Scan(&uploader); e != nil || uploader != "authenticated-uploader" {
		t.Fatal(uploader, e)
	}
	if e = s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM agent_states)+(SELECT count(*) FROM proposed_actions)`).Scan(&fake); e != nil || fake != 0 {
		t.Fatal("fake producer", fake, e)
	}
}
