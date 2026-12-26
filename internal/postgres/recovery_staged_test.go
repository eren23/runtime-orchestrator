package postgres

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// Real PostgreSQL + real Kubernetes adapter against the independent loopback
// wire fixture. Pause the first resource POST inside the server, revoke through
// a second Store, then resume the same Progress call and its real save callback.
// This proves cooperative admission, not actual external credential fencing.
func TestRecoveryStagedSaveFencesDependentMutation(t *testing.T) {
	for _, clear := range []bool{false, true} {
		t.Run(map[bool]string{false: "hold", true: "hold-clear"}[clear], func(t *testing.T) {
			s, url := database(t)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			control, e := Open(ctx, url)
			if e != nil {
				t.Fatal(e)
			}
			defer control.Close()
			bindFixtureRecovery(t, control)
			launch := &runtimeLauncher{}
			f := runtimetest.NewKubernetes(t, launch)
			cfg := testRuntimeConfig(&runtimeProvider{})
			cfg.Provider = f.Provider
			cfg.HTTP = f.Provider.RunnerHTTP()
			cfg.Pool.SettlementMode = "reserved_maximum_estimate"
			if e = s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
				t.Fatal(e)
			}
			act, in := recoveryProgressInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "staged-revoke"}, "a", cfg)
			entered, resume := make(chan struct{}), make(chan struct{})
			var once sync.Once
			release := func() { once.Do(func() { close(resume) }) }
			defer release()
			first := true
			f.BeforeCreate = func() error {
				if first {
					first = false
					close(entered)
					select {
					case <-resume:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			}
			done := make(chan error, 1)
			go func() { _, _, err := s.RemoteStepProgress(ctx, act, in); done <- err }()
			select {
			case <-entered:
			case err := <-done:
				t.Fatalf("returned before first POST: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			before, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
			if e != nil || !bytes.Contains(before.Object, []byte("sandbox_dispatched")) {
				t.Fatalf("durable first dispatch: %+v %v", before, e)
			}
			heldBefore, e := s.Get(ctx, in.Scope)
			if e != nil || heldBefore.Reserved.Micros == 0 {
				t.Fatal(heldBefore, e)
			}
			if clear {
				holdClearForABA(t, control, ctx)
			} else {
				if _, e = control.ChangeRecovery(ctx, "fixture", recovery.Command{OperationID: "stage-hold", IdempotencyKey: "stage-hold", ExpectedEpoch: 1, ExpectedGeneration: 1, Action: "hold", Reason: "revoke between original stages"}); e != nil {
					t.Fatal(e)
				}
			}
			release()
			select {
			case e = <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if !errors.Is(e, core.ErrDenied) {
				t.Fatalf("later checkpoint not denied: %v", e)
			}
			f.Mu.Lock()
			wire := append([]string(nil), f.Requests...)
			creates, executes, objects := f.Creates, f.Executes, len(f.Objects)
			f.Mu.Unlock()
			if creates != 1 || executes != 0 || objects != 2 {
				t.Fatalf("dependent mutation after revocation: creates=%d execute=%d objects=%d wire=%v", creates, executes, objects, wire)
			}
			for _, request := range wire {
				if strings.HasPrefix(request, "POST ") && !strings.HasSuffix(request, "/sandboxes") || strings.HasPrefix(request, "PATCH ") {
					t.Fatalf("later fresh mutation: %v", wire)
				}
			}
			after, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
			if e != nil || !bytes.Equal(before.Input, after.Input) || !bytes.Equal(before.Placement, after.Placement) || !bytes.Equal(before.Object, after.Object) || after.Attempt != before.Attempt {
				t.Fatalf("original evidence changed: %v", e)
			}
			recoveryState, e := s.RecoveryState(ctx)
			if e != nil {
				t.Fatal(e)
			}
			proof := recoveryProof("stage-cleanup", "recovery_transport", in.Scope, after.Attempt, after.State, program.Digest(after.Input))
			proof.Agent = in.AgentID
			proof.Generation = recoveryState.Generation
			proof.Coverage = append(proof.Coverage, "runtime_cleanup")
			activation := fixtureActivation()
			activation.Evidence = []recovery.Evidence{proof}
			if e = s.ConfigureRecovery(ctx, activation); e != nil {
				t.Fatal(e)
			}
			// Original lookup remains possible. A missing Secret is still uncertainty,
			// never permission to recreate it or discard the owned Sandbox/physical hold.
			if e = s.ReconcileRuntimeCleanup(ctx, in.Scope, in.AgentID, in.DecisionID); !errors.Is(e, runtimewire.ErrUnknown) {
				t.Fatalf("original partial cleanup: %v", e)
			}
			f.Mu.Lock()
			lookupWire := append([]string(nil), f.Requests[len(wire):]...)
			creates = f.Creates
			f.Mu.Unlock()
			if len(lookupWire) < 2 || creates != 1 {
				t.Fatalf("original observations missing or created: %v", lookupWire)
			}
			for _, request := range lookupWire {
				if !strings.HasPrefix(request, "GET ") {
					t.Fatalf("partial cleanup mutated unexpectedly: %v", lookupWire)
				}
			}
			var held bool
			if e = s.pool.QueryRow(ctx, `SELECT NOT released FROM runtime_attempts WHERE attempt=$1`, after.Attempt).Scan(&held); e != nil || !held {
				t.Fatal("original physical ownership lost", held, e)
			}
			x, e := s.Get(ctx, in.Scope)
			if e != nil || x.Reserved != heldBefore.Reserved || x.Used != heldBefore.Used {
				t.Fatal("original financial hold changed", x, e)
			}
		})
	}
}

// Fresh generation stages succeed, then independently constrained original
// cleanup still uses providerSaver's nil-admission branch under a newer hold.
func TestRecoveryStagedFreshGenerationAndHeldOriginalCleanup(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	holdClearForABA(t, s, ctx)
	launch := &runtimeLauncher{}
	f := runtimetest.NewKubernetes(t, launch)
	cfg := testRuntimeConfig(&runtimeProvider{})
	cfg.Provider = f.Provider
	cfg.HTTP = f.Provider.RunnerHTTP()
	cfg.Pool.SettlementMode = "reserved_maximum_estimate"
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte(strings.Repeat("k", 32)), true); e != nil {
		t.Fatal(e)
	}
	act, in := recoveryProgressInput(t, s, core.Scope{OrganizationID: "org", ExperimentID: "staged-current"}, "a", cfg)
	if _, pr, e := runtimeStepToEnd(ctx, s, act, in); e != nil || pr.State != runtimewire.Completed {
		t.Fatal("current-generation stages", pr, e)
	}
	if _, e := s.ChangeRecovery(ctx, "fixture", recovery.Command{OperationID: "cleanup-hold", IdempotencyKey: "cleanup-hold", ExpectedEpoch: 1, ExpectedGeneration: 3, Action: "hold", Reason: "retain constrained original cleanup"}); e != nil {
		t.Fatal(e)
	}
	r, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
	if e != nil {
		t.Fatal(e)
	}
	proof := recoveryProof("known-cleanup", "recovery_transport", in.Scope, r.Attempt, r.State, program.Digest(r.Input))
	proof.Agent = in.AgentID
	proof.Generation = 4
	proof.Coverage = append(proof.Coverage, "runtime_cleanup")
	a := fixtureActivation()
	a.Evidence = []recovery.Evidence{proof}
	if e = s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	for i := 0; i < 4; i++ {
		e = s.ReconcileRuntimeCleanup(ctx, in.Scope, in.AgentID, in.DecisionID)
		if e == nil {
			break
		}
		if !errors.Is(e, runtimewire.ErrUnknown) {
			t.Fatal(e)
		}
	}
	if e != nil {
		t.Fatal("held original cleanup", e)
	}
	f.Mu.Lock()
	creates, executes, left := f.Creates, f.Executes, len(f.Objects)
	f.Mu.Unlock()
	if creates != 2 || executes != 1 || launch.calls != 1 || left != 0 {
		t.Fatalf("wire/runner witness %d/%d/%d/%d", creates, executes, launch.calls, left)
	}
	after, e := s.readAttempt(ctx, in.Scope, in.AgentID, in.DecisionID)
	if e != nil || !bytes.Equal(r.Input, after.Input) || !bytes.Equal(r.Placement, after.Placement) || after.Attempt != r.Attempt || after.Cleanup != "confirmed" {
		t.Fatal("original identity/cleanup", after, e)
	}
	x, e := s.Get(ctx, in.Scope)
	if e != nil || x.Reserved.Micros != 0 || x.Used.Micros != cfg.Pool.Maximum.Micros {
		t.Fatal(x, e)
	}
}
