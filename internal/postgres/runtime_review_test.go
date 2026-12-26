package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
	"strings"
	"testing"
	"time"
)

func TestTerminationObservationPersistsBeforeFinalizerAndAfterLostReply(t *testing.T) {
	s, dsn := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	witness, e := pgx.Connect(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer witness.Close(context.Background())
	launch := &runtimeLauncher{}
	f := runtimetest.NewKubernetes(t, launch)
	f.LoseRemove = true
	f.ConflictAdds = 1
	cfg := testRuntimeConfig(&runtimeProvider{})
	cfg.Provider = f.Provider
	cfg.HTTP = f.Provider.RunnerHTTP()
	cfg.Pool.SettlementMode = "reserved_maximum_estimate"
	key := []byte(strings.Repeat("k", 32))
	if e = s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Micros: 20})
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
	a := registerProgress(t, s, k, "a", program.Script{Version: "oci-step/v1", OCI: &program.OCI{PoolID: "p", PoolRevision: "r1", ProfileRevision: "bounded-v1", Image: cfg.Pool.Image}})
	s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "start", Data: []byte(`{}`)})
	n, e := s.NextInput(ctx, a)
	if e != nil {
		t.Fatal(e)
	}
	var persisted []byte
	var finished time.Time
	checks := 0
	read := func() ([]byte, error) {
		var raw []byte
		e := witness.QueryRow(ctx, `SELECT object FROM runtime_attempts WHERE org=$1 AND run=$2 AND agent='a' AND decision=$3`, k.OrganizationID, k.ExperimentID, n.Input.DecisionID).Scan(&raw)
		var o runtimewire.Object
		if e != nil {
			return nil, e
		}
		if e = json.Unmarshal(raw, &o); e != nil {
			return nil, e
		}
		return o.ProviderState, nil
	}
	f.BeforeCreate = func() error {
		var owners, holds int
		e := witness.QueryRow(ctx, `SELECT (SELECT count(*) FROM runtime_attempts WHERE NOT released),(SELECT count(*) FROM effects WHERE maximum_micros=10 AND state='dispatched')`).Scan(&owners, &holds)
		if e != nil || owners != 1 || holds != 1 {
			return fmt.Errorf("provider mutation before atomic slot+money commit: owners=%d holds=%d err=%v", owners, holds, e)
		}
		return nil
	}
	addChecks := 0
	f.BeforeAdd = func() error {
		addChecks++
		raw, e := read()
		if e != nil {
			return e
		}
		var state struct {
			Phase             string
			FinalizerAttempts int
		}
		if e = json.Unmarshal(raw, &state); e != nil {
			return e
		}
		if state.Phase != "finalizer_dispatched" || state.FinalizerAttempts != addChecks {
			return fmt.Errorf("missing durable dispatch %d: %s", addChecks, raw)
		}
		return nil
	}
	f.BeforeRemove = func() error {
		checks++
		var held int
		if e := witness.QueryRow(ctx, `SELECT count(*) FROM runtime_attempts WHERE NOT released`).Scan(&held); e != nil || held != 0 {
			return fmt.Errorf("exact terminated incarnation still owns physical slot before residue removal: held=%d err=%v", held, e)
		}

		raw, e := read()
		if e != nil {
			return e
		}
		var state struct {
			Termination *struct {
				PodUID, PodName, PodResourceVersion, ContainerName, ContainerID, NodeName string
				RestartCount                                                              int
				FinishedAt, ObservedAt                                                    time.Time
			}
		}
		if e = json.Unmarshal(raw, &state); e != nil {
			return e
		}
		v := state.Termination
		if v == nil || v.PodUID != "pod-uid" || v.PodName == "" || v.PodResourceVersion == "" || v.ContainerName != "runner" || v.ContainerID != "container-1" || v.NodeName != "fixture-node" || v.RestartCount != 0 || v.FinishedAt.IsZero() || v.ObservedAt.Before(v.FinishedAt) || v.ObservedAt.After(time.Now()) {
			return fmt.Errorf("missing exact durable termination observation: %s", raw)
		}
		finished = v.FinishedAt
		persisted = bytes.Clone(raw)
		return nil
	}
	// The rejected finalizer patch keeps the pod pending: the read gives no error and the step stays in provisioning.
	if _, pr, e := s.RemoteStepProgress(ctx, a, n.Input); e != nil || pr.State != runtimewire.Provisioning {
		t.Fatal("RV conflict was not rejected", pr, e)
	}
	if f.Executes != 0 {
		t.Fatal("executed before finalizer protection")
	}
	if _, pr, e := runtimeStepToEnd(ctx, s, a, n.Input); e != nil || pr.State != runtimewire.Completed {
		t.Fatal(pr, e)
	}
	// The progress path only makes the cleanup due. The cleanup worker runs this first pass on the plane. Like the
	// pass inside the old synchronous step, it stops the Sandbox, and its uncertain outcome is not checked here.
	_ = s.ReconcileRuntimeCleanup(ctx, k, "a", n.Input.DecisionID)
	if e = s.ReconcileRuntimeCleanup(ctx, k, "a", n.Input.DecisionID); e == nil {
		t.Fatal("lost removal reply not uncertain")
	}
	if checks != 1 || addChecks != 2 || len(persisted) == 0 {
		t.Fatal("pre-removal independent SQL witness absent", checks)
	}
	after, e := read()
	if e != nil || !bytes.Equal(after, persisted) {
		t.Fatal("lost reply erased observation", e)
	}
	x, _ := s.Get(ctx, k)
	if x.Reserved.Micros != 10 {
		t.Fatal("uncertainty prematurely released", x)
	}
	metadata, e := s.AttemptMetadata(ctx, k, "a", "runtime", n.Input.DecisionID, 20, "")
	if e != nil || len(metadata) != 1 || metadata[0]["physical_state"] != "released" {
		t.Fatal("physical hold/termination not independently inspectable", metadata, e)
	}

	recovered, e := Open(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, recovered)
	defer recovered.Close()
	if e = recovered.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, key, true); e != nil {
		t.Fatal(e)
	}
	if e = recovered.ReconcileRuntimeCleanup(ctx, k, "a", n.Input.DecisionID); e != nil {
		t.Fatal(e)
	}
	after, e = read()
	if e != nil || !bytes.Equal(after, persisted) || finished.IsZero() {
		t.Fatal("recovery rewrote observation", e)
	}
	x, _ = recovered.Get(ctx, k)
	if x.Reserved.Micros != 0 || x.Used.Micros != 10 || f.Executes != 1 || launch.calls != 1 {
		t.Fatal(x, f.Executes, launch.calls)
	}
}
