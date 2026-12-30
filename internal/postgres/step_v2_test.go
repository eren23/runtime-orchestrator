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
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
)

func v2RuntimeInput(t *testing.T, s *Store) (program.Input, runtimewire.PoolConfig, execution.ArtifactRef, execution.Activation) {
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
	manifest := inputManifest(st.Ref)
	prog := program.Script{Version: "oci-step/v2", InputManifest: manifest, OCI: &program.OCI{PoolID: cfg.Pool.ID, PoolRevision: cfg.Pool.Revision, ProfileRevision: cfg.Pool.ProfileRevision, Image: cfg.Pool.Image}}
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
func TestV2HydrationPersistsExactBundleAndRevocationFencesBothDispatchPaths(t *testing.T) {
	for _, progress := range []bool{false, true} {
		t.Run(map[bool]string{false: "legacy", true: "progress"}[progress], func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			in, cfg, ref, _ := v2RuntimeInput(t, s)
			if in.Version != 2 || !bytes.Equal(in.InputManifest, in.Program.InputManifest) {
				t.Fatal("manifest selection missing")
			}
			attempt, err := s.admitRuntime(ctx, in, cfg)
			if err != nil {
				t.Fatal(err)
			}
			decoded, bundle, err := inputbundle.DecodeStepV2(attempt.Input)
			if err != nil || !bytes.Equal(decoded.InputManifest, in.InputManifest) || string(bundle.Files[0].Content) != "exact π 9007199254740993\n" {
				t.Fatal("bundle", err)
			}
			if _, err = s.GrantArtifactRead(ctx, in.Scope, "operator", execution.ReadGrant{Version: 1, OperationID: "revoke", IdempotencyKey: "revoke", ExpectedRevision: 1, AgentID: in.AgentID, Ref: ref, Allow: false}); err != nil {
				t.Fatal(err)
			}
			retry, err := s.admitRuntime(ctx, in, cfg)
			if err != nil || !bytes.Equal(retry.Input, attempt.Input) {
				t.Fatal("retry rehydrated", err)
			}
			var placement runtimewire.Placement
			json.Unmarshal(attempt.Placement, &placement)
			if progress {
				placement.ProvisionDeadline = &placement.Deadline
				_, _, err = s.claimProgressExecution(ctx, in, placement, attempt, runtimewire.Object{})
			} else {
				_, err = s.runtimeTransition(ctx, in, "ready", "executing")
			}
			if !errors.Is(err, core.ErrDenied) {
				t.Fatal("revoked Execute authority accepted", err)
			}
		})
	}
}

func TestV2DecisionPreservesManifestSelectionAndServerArtifactIDs(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	in, cfg, _, a := v2RuntimeInput(t, s)
	attempt, err := s.admitRuntime(ctx, in, cfg)
	if err != nil {
		t.Fatal(err)
	}
	replacement := append([]byte(" \n"), []byte(`{"version":1,"application":"a","application_version":"2","instructions":"updated","files":[]}`)...)
	replacement = append(replacement, bytes.Repeat([]byte(" "), 65536-len(replacement))...)
	content := bytes.Repeat([]byte("x"), 65536)
	state := append([]byte(`"`), append(bytes.Repeat([]byte("s"), 32766), '"')...)
	out := program.Output{Version: 2, State: state, NextInputManifest: replacement, Actions: []program.Action{{Kind: "artifact", Content: content, MediaType: "text/plain", Artifact: &program.Artifact{Digest: program.Digest(content), Size: int64(len(content))}}}}
	result := runtimewire.Result{StepVersion: 2, State: "completed", Output: runtimewire.OutputBytes(out)}
	result.OutputDigest = program.Digest(result.Output)
	raw, _ := json.Marshal(result)
	if _, err = s.pool.Exec(ctx, `UPDATE runtime_attempts SET result=$1,state='result' WHERE attempt=$2`, raw, attempt.Attempt); err != nil {
		t.Fatal(err)
	}
	got, err := s.RecordDecision(ctx, in, out)
	if err != nil {
		t.Fatal("v2 record", err)
	}
	legacy := got
	legacy.Version = 0
	legacy.NextInputManifest = nil
	if _, err := s.pool.Exec(ctx, `UPDATE agent_decisions SET output=$1 WHERE decision=$2`, decisionOutputBytes(legacy), in.DecisionID); err == nil {
		t.Fatal("v1 SQL limit relaxed")
	}
	if got.Actions[0].ID != program.ActionID(in.DecisionID, 0) || got.Actions[0].Artifact.ID != got.Actions[0].ID {
		t.Fatal("IDs not assigned")
	}
	if _, err = s.AppendEvent(ctx, in.Scope, in.AgentID, execution.Submission{Version: 1, EventID: "next", ExpectedRevision: 1, Kind: "anything", Data: []byte(`{}`)}); err != nil {
		t.Fatal(err)
	}
	// Mark only this prepared artifact delivered; this test isolates manifest selection.
	if _, err = s.pool.Exec(ctx, `UPDATE proposed_actions SET state='delivered' WHERE action=$1`, got.Actions[0].ID); err != nil {
		t.Fatal(err)
	}
	next, err := s.NextInput(ctx, a)
	if err != nil || !bytes.Equal(next.Input.InputManifest, replacement) {
		t.Fatal("next selected manifest", err, string(next.Input.InputManifest))
	}
	replay, found, err := s.ReadDecision(ctx, in)
	if err != nil || !found || !bytes.Equal(replay.NextInputManifest, replacement) {
		t.Fatal("exact replay", err)
	}
}

func TestV2RuntimeRetryDoesNotCreateFreshAttemptIdentity(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	in, _, _, a := v2RuntimeInput(t, s)
	// The step has an attempt, so its outcome is uncertain.
	if _, _, err := s.RemoteStepProgress(ctx, a, in); err != nil {
		t.Fatal(err)
	}
	if err := s.BlockActivation(ctx, a, "progression_failed"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RetryAgent(ctx, in.Scope, in.AgentID, execution.Retry{Version: 1, OperationID: "retry", IdempotencyKey: "retry", ExpectedRevision: 1, ExpectedGeneration: 1}); !errors.Is(err, core.ErrDenied) {
		t.Fatal("v2 retry admitted", err)
	}
}

func TestV2RecordedResultEnforcesVersionAndPoolOutputLimit(t *testing.T) {
	in := program.Input{Version: 2, DecisionID: "d"}
	output := runtimewire.OutputBytes(program.Output{Version: 2, State: []byte(`{}`)})
	result := runtimewire.Result{StepVersion: 2, State: "completed", Output: output, OutputDigest: program.Digest(output)}
	pool := runtimewire.Pool{StepVersion: 2, OutputLimit: len(output)}
	if _, err := validateRuntimeResult(in, pool, result); err != nil {
		t.Fatal("exact bound", err)
	}
	pool.OutputLimit--
	if _, err := validateRuntimeResult(in, pool, result); err == nil {
		t.Fatal("pool encoded limit bypassed")
	}
	pool.OutputLimit++
	result.StepVersion = 0
	if _, err := validateRuntimeResult(in, pool, result); err == nil {
		t.Fatal("step version mismatch accepted")
	}
}

func TestRuntimeResultRejectsChildVersionDowngradeAndEnvelopeMismatch(t *testing.T) {
	for _, tc := range []struct{ input, step, output int }{{2, 2, 0}, {1, 2, 0}, {1, 0, 2}} {
		in := program.Input{Version: tc.input, DecisionID: "d"}
		raw := runtimewire.OutputBytes(program.Output{Version: tc.output, State: []byte(`{}`)})
		pool := runtimewire.Pool{StepVersion: map[int]int{1: 0, 2: 2}[tc.input], OutputLimit: program.MaxOutputV2}
		if _, err := validateRuntimeResult(in, pool, runtimewire.Result{StepVersion: tc.step, State: "completed", Output: raw, OutputDigest: program.Digest(raw)}); err == nil {
			t.Fatal("version mismatch accepted", tc)
		}
	}
}
