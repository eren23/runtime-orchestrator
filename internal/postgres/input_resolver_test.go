package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"testing"
)

func inputRequest(op string, b []byte) execution.InputIngest {
	return execution.InputIngest{Version: 1, OperationID: op, IdempotencyKey: op, ExpectedRevision: 1, MediaType: "text/plain", Size: int64(len(b)), SHA256: program.Digest(b), Content: b}
}
func activeInput(t *testing.T, s *Store, k core.Scope, agent string) program.Input {
	t.Helper()
	ctx := context.Background()
	registerScript(t, s, k, agent, program.Script{Version: "scripted/v1", CopyEvent: true})
	if _, e := s.AppendEvent(ctx, k, agent, execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, activationFor(k, agent, 1))
	if e != nil {
		t.Fatal(e)
	}
	return n.Input
}
func inputManifest(ref execution.ArtifactRef) []byte {
	b, _ := json.Marshal(inputbundle.InputManifest{Version: 1, Application: "portable", ApplicationVersion: "1", Instructions: "Read exact input", Files: []inputbundle.InputFile{{Path: "data/source.txt", Ref: ref}}})
	return append([]byte(" \n"), b...)
}
func TestInputManifestResolverSharedGrantRevocationAndPeerSealing(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	in := activeInput(t, s, k, "a")
	peer := activeInput(t, s, k, "b")
	content := []byte(" exact π 9007199254740993\n")
	st, e := s.IngestInput(ctx, k, "authenticated", inputRequest("upload", content))
	if e != nil {
		t.Fatal(e)
	}
	raw := inputManifest(st.Ref)
	if _, e = s.ResolveInputManifest(ctx, in, raw); !errors.Is(e, core.ErrDenied) {
		t.Fatal("ungranted input", e)
	}
	for _, agent := range []string{"a", "b"} {
		q := execution.ReadGrant{Version: 1, OperationID: "grant-" + agent, IdempotencyKey: "grant-" + agent, ExpectedRevision: 1, AgentID: agent, Ref: st.Ref, Allow: true}
		if _, e = s.GrantArtifactRead(ctx, k, "authenticated", q); e != nil {
			t.Fatal(e)
		}
	}
	for _, trusted := range []program.Input{in, peer} {
		bundle, e := s.ResolveInputManifest(ctx, trusted, raw)
		if e != nil || !bytes.Equal(bundle.Manifest, raw) || len(bundle.Files) != 1 || !bytes.Equal(bundle.Files[0].Content, content) {
			t.Fatal(bundle, e)
		}
	}
	changed := st.Ref
	changed.MediaType = "application/json"
	if _, e = s.ResolveInputManifest(ctx, in, inputManifest(changed)); !errors.Is(e, core.ErrDenied) {
		t.Fatal("ref mismatch", e)
	}
	foreign := st.Ref
	foreign.ID = "input-missing"
	_, missing := s.ResolveInputManifest(ctx, in, inputManifest(foreign))
	if !errors.Is(missing, core.ErrDenied) {
		t.Fatal("missing leak", missing)
	}
	forged := in
	forged.ActivationGeneration++
	if _, e = s.ResolveInputManifest(ctx, forged, raw); !errors.Is(e, core.ErrDenied) {
		t.Fatal("stale activation", e)
	}
	revoke := execution.ReadGrant{Version: 1, OperationID: "revoke", IdempotencyKey: "revoke", ExpectedRevision: 1, AgentID: "a", Ref: st.Ref, Allow: false}
	if _, e = s.GrantArtifactRead(ctx, k, "authenticated", revoke); e != nil {
		t.Fatal(e)
	}
	if e = s.RecheckInputManifest(ctx, in, raw); !errors.Is(e, core.ErrDenied) {
		t.Fatal("revocation after hydration", e)
	}
	if _, e = s.ResolveInputManifest(ctx, peer, raw); e != nil {
		t.Fatal("independent grant revoked", e)
	}
	if _, e = s.pool.Exec(ctx, `UPDATE agent_step_grants SET deadline=now()-interval '1 second' WHERE agent='b'`); e != nil {
		t.Fatal(e)
	}
	if _, e = s.ResolveInputManifest(ctx, peer, raw); !errors.Is(e, core.ErrDenied) {
		t.Fatal("expired step grant", e)
	}
}

func TestInputResolverOwnOutputAndExplicitPeerGrant(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	a := artifactSetup(t, s, k, "producer")
	if _, e := s.DispatchAction(ctx, a); e != nil {
		t.Fatal(e)
	}
	if _, e := s.AppendEvent(ctx, k, "producer", execution.Submission{Version: 1, EventID: "next", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{}`)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	acts, e := s.Actions(ctx, k, "producer", 0, 10)
	if e != nil || len(acts) != 1 {
		t.Fatal(acts, e)
	}
	ref := execution.ArtifactRef{Version: 1, ID: acts[0].ID, SHA256: program.Digest([]byte(`{"answer":42}`)), Size: 13, MediaType: "application/json"}
	if _, e = s.ResolveArtifactForInput(ctx, n.Input, ref); e != nil {
		t.Fatal("producer self read", e)
	}
	peer := activeInput(t, s, k, "peer")
	if _, e = s.ResolveArtifactForInput(ctx, peer, ref); !errors.Is(e, core.ErrDenied) {
		t.Fatal("peer output/checkpoint read", e)
	}
	q := execution.ReadGrant{Version: 1, OperationID: "explicit", IdempotencyKey: "explicit", ExpectedRevision: 1, AgentID: "peer", Ref: ref, Allow: true}
	if _, e = s.GrantArtifactRead(ctx, k, "authenticated", q); e != nil {
		t.Fatal(e)
	}
	if _, e = s.ResolveArtifactForInput(ctx, peer, ref); e != nil {
		t.Fatal("explicit peer grant", e)
	}
}
