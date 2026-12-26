package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
)

// This is an explicitly labeled launcher double. Real Linux launcher permission
// evidence is supplied separately; this fixture exercises durable coordination.
func runV2Fixture(raw []byte) ([]byte, error) {
	in, bundle, err := inputbundle.DecodeStepV2(raw)
	if err != nil {
		return nil, err
	}
	out := program.Output{Version: 2, State: []byte(`"awaiting"`)}
	switch string(in.State) {
	case `"awaiting"`:
		var receipt execution.PublicationReceipt
		if json.Unmarshal(in.PublicationReceipt, &receipt) != nil || receipt.Validate() != nil {
			return nil, core.ErrDenied
		}
		manifest, _ := json.Marshal(inputbundle.InputManifest{Version: 1, Application: "checkpoint", ApplicationVersion: "1", Files: []inputbundle.InputFile{{Path: "checkpoint/state.txt", Ref: receipt.Ref}}})
		out.State = []byte(`"resume"`)
		out.NextInputManifest = manifest
		out.Actions = []program.Action{{Kind: "message", Recipient: in.AgentID, Message: []byte(`{}`)}}
	case `"resume"`:
		if len(bundle.Files) != 1 || !bytes.Equal(bundle.Files[0].Content, []byte("checkpoint")) {
			return nil, core.ErrInvalid
		}
		out.State = []byte(`"finished"`)
		out.Actions = []program.Action{{Kind: "finish"}}
	default:
		if len(bundle.Files) != 1 || len(bundle.Files[0].Content) == 0 {
			return nil, core.ErrInvalid
		}
		out.Actions = []program.Action{{Kind: "artifact", Content: []byte("checkpoint"), MediaType: "text/plain", Artifact: &program.Artifact{Digest: program.Digest([]byte("checkpoint")), Size: 10}}}
	}
	return runtimewire.OutputBytes(out), nil
}
func TestV2HTTPRunnerCheckpointFlowSurvivesLostExecuteReply(t *testing.T) {
	s, dsn := database(t)
	ctx := context.Background()
	in, cfg, _, a := progressV2RuntimeInput(t, s)
	provider := cfg.Provider.(*runtimeProvider)
	provider.launch.v2 = true
	provider.lostExecute = true
	// Actual PostgreSQL restart/reopen of the store before continuation; fixture
	// provider retains the original runner/result just as a surviving pool would.
	if _, pr, err := s.RemoteStepProgress(ctx, a, in); err != nil || pr.State == runtimewire.Completed {
		t.Fatal("lost Execute reply not injected", pr, err)
	}
	reopened, err := Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	bindFixtureRecovery(t, reopened)
	defer reopened.Close()
	if err = reopened.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, s.runtimeKey, true); err != nil {
		t.Fatal(err)
	}
	for step := 0; step < 3; step++ {
		if step > 0 {
			next, err := reopened.NextInput(ctx, a)
			if err != nil || next.Closed {
				t.Fatal("next", step, err)
			}
			in = next.Input
		}
		out, pr, err := runtimeStepToEnd(ctx, reopened, a, in)
		if err != nil || pr.State != runtimewire.Completed {
			t.Fatal("runtime", step, pr, err)
		}
		if _, err = reopened.RecordDecision(ctx, in, out); err != nil {
			t.Fatal("record", step, err)
		}
		for i := 0; i < 3; i++ {
			done, err := reopened.DispatchAction(ctx, a)
			if err != nil {
				t.Fatal(err)
			}
			if done {
				break
			}
		}
		if err = reopened.DrainPublicationReceipts(ctx); err != nil {
			t.Fatal(err)
		}
	}
	agent, err := reopened.Agent(ctx, in.Scope, in.AgentID)
	if err != nil || agent.Status != "finished" {
		t.Fatal(agent, err)
	}
	if provider.launch.calls != 3 || provider.creates != 3 {
		t.Fatal("duplicate paid execution", provider.launch.calls, provider.creates)
	}
	var receipts, origins, deliveries int
	if err = reopened.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM artifact_publication_receipts),(SELECT count(*) FROM artifact_event_origins),(SELECT count(*) FROM artifact_publication_deliveries WHERE state='delivered')`).Scan(&receipts, &origins, &deliveries); err != nil || receipts != 1 || origins != 1 || deliveries != 1 {
		t.Fatal("publication dedup", receipts, origins, deliveries, err)
	}
}

// progressV2RuntimeInput is v2RuntimeInput on progress version 1, with a program that asks for the sender of a message. It also returns the v1 activation of agent a.
func progressV2RuntimeInput(t *testing.T, s *Store) (program.Input, runtimewire.PoolConfig, execution.ArtifactRef, execution.Activation) {
	t.Helper()
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "r"}
	p := &runtimeProvider{t: t, s: s}
	cfg := testRuntimeConfig(p)
	cfg.Pool.StepVersion = 2
	cfg.Pool.ProfileRevision = "bounded-v2"
	cfg.Pool.OutputLimit = program.MaxOutputV2
	if err := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); err != nil {
		t.Fatal(err)
	}
	limits := execution.DefaultLimits()
	limits.StateBytes = program.MaxStateV2
	if _, err := s.CreateExecution(ctx, k, core.Budget{Micros: 100}, limits); err != nil {
		t.Fatal(err)
	}
	st, err := s.IngestInput(ctx, k, "operator", inputRequest("upload", []byte("exact π 9007199254740993\n")))
	if err != nil {
		t.Fatal(err)
	}
	prog := program.Script{Version: "oci-step/v2", MessageSender: true, InputManifest: inputManifest(st.Ref), OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}}
	a := registerProgress(t, s, k, "a", prog)
	if _, err = s.GrantArtifactRead(ctx, k, "operator", execution.ReadGrant{Version: 1, OperationID: "grant", IdempotencyKey: "grant", ExpectedRevision: 1, AgentID: "a", Ref: st.Ref, Allow: true}); err != nil {
		t.Fatal(err)
	}
	if _, err = s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "ordinary", Data: []byte(`{"not":"manifest"}`)}); err != nil {
		t.Fatal(err)
	}
	next, err := s.NextInput(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	return next.Input, cfg, st.Ref, a
}
