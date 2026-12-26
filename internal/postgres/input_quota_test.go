package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"sync"
	"testing"
)

func TestInputTwoStoresRaceGlobalLastSlot(t *testing.T) {
	s, url := database(t)
	ctx := context.Background()
	other, e := Open(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, other)
	defer other.Close()
	l := testArtifactLimits()
	l.Objects = 1
	l.TenantObjects = 1
	l.RunObjects = 1
	l.Pending = 1
	for _, store := range []*Store{s, other} {
		if err := store.ConfigureArtifactLimits(ctx, &l); err != nil {
			t.Fatal(err)
		}
	}
	scopes := []core.Scope{{OrganizationID: "o", ExperimentID: "r1"}, {OrganizationID: "o", ExperimentID: "r2"}}
	for _, k := range scopes {
		if _, e = s.Create(ctx, k, core.Budget{}); e != nil {
			t.Fatal(e)
		}
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for i, store := range []*Store{s, other} {
		wg.Add(1)
		go func(i int, store *Store) {
			defer wg.Done()
			<-start
			_, e := store.IngestInput(ctx, scopes[i], "actor", inputRequest("upload", []byte("x")))
			results <- e
		}(i, store)
	}
	close(start)
	wg.Wait()
	close(results)
	success, full := 0, 0
	for e := range results {
		if e == nil {
			success++
		} else if errors.Is(e, core.ErrExhausted) {
			full++
		} else {
			t.Fatal(e)
		}
	}
	if success != 1 || full != 1 {
		t.Fatal(success, full)
	}
}

func TestInputLocalQuotaLockSerializesCrossRunPendingSlot(t *testing.T) {
	s, url := database(t)
	ctx := context.Background()
	other, e := Open(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, other)
	defer other.Close()
	scopes := []core.Scope{{OrganizationID: "o", ExperimentID: "seed"}, {OrganizationID: "o", ExperimentID: "r1"}, {OrganizationID: "o", ExperimentID: "r2"}}
	for _, k := range scopes {
		if _, e = s.Create(ctx, k, core.Budget{}); e != nil {
			t.Fatal(e)
		}
	}
	prepare := func(k core.Scope, agent string, count int) (program.Input, program.Output) {
		actions := make([]program.Instruction, count)
		for i := range actions {
			actions[i] = program.Instruction{Kind: "artifact", Content: []byte("x"), MediaType: "text/plain"}
		}
		registerScript(t, s, k, agent, program.Script{Version: "scripted/v1", CopyEvent: true, Actions: actions})
		if _, e = s.AppendEvent(ctx, k, agent, execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{}`)}); e != nil {
			t.Fatal(e)
		}
		n, e := s.NextInput(ctx, activationFor(k, agent, 1))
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
		return n.Input, out
	}
	for i := 0; i < 9; i++ {
		in, out := prepare(scopes[0], fmt.Sprint("seed", i), 7)
		if _, e = s.RecordDecision(ctx, in, out); e != nil {
			t.Fatal(e)
		}
	}
	var before int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM local_artifact_owners`).Scan(&before); e != nil || before != 63 {
		t.Fatal("precondition: exactly63 pending owners", before, e)
	}
	in1, out1 := prepare(scopes[1], "a", 1)
	in2, out2 := prepare(scopes[2], "b", 1)
	var configured bool
	if e = s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM artifact_storage_config)`).Scan(&configured); e != nil || configured {
		t.Fatal("test must have no S3 config row", configured, e)
	}
	start := make(chan struct{})
	results := make(chan error, 2)
	go func() { <-start; _, e := s.RecordDecision(ctx, in1, out1); results <- e }()
	go func() { <-start; _, e := other.RecordDecision(ctx, in2, out2); results <- e }()
	close(start)
	success, full := 0, 0
	for i := 0; i < 2; i++ {
		e := <-results
		if e == nil {
			success++
		} else if errors.Is(e, core.ErrExhausted) {
			full++
		} else {
			t.Fatal(e)
		}
	}
	var owners int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM local_artifact_owners`).Scan(&owners); e != nil || owners != 64 || success != 1 || full != 1 {
		t.Fatal(owners, success, full, e)
	}
}

// The removed S3 store wrote one artifact_storage_config row. Each local
// artifact admission and the startup check refuse a database with that row.
func TestObjectStoreBindingRefusesLocalAdmission(t *testing.T) {
	for _, kind := range []string{"input", "local_decision", "local_dispatch"} {
		for _, bound := range []bool{false, true} {
			t.Run(fmt.Sprint(kind, "_bound_", bound), func(t *testing.T) {
				s, _ := database(t)
				ctx := context.Background()
				k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
				if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
					t.Fatal(e)
				}
				var local func() error
				switch kind {
				case "input":
					local = func() error { _, e := s.IngestInput(ctx, k, "actor", inputRequest("upload", []byte("x"))); return e }
				case "local_dispatch":
					a := artifactSetup(t, s, k, "a")
					local = func() error { _, e := s.DispatchAction(ctx, a); return e }
				case "local_decision":
					registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", FromEvent: true, MediaType: "application/json"}}})
					if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: []byte(`{}`)}); e != nil {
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
					out.Actions[0].ID = program.ActionID(n.Input.DecisionID, 0)
					local = func() error { _, e := s.RecordDecision(ctx, n.Input, out); return e }
				}
				if bound {
					if _, e := s.pool.Exec(ctx, `INSERT INTO artifact_storage_config(singleton,configuration) VALUES(true,'legacy')`); e != nil {
						t.Fatal(e)
					}
				}
				startup, admission := s.RequireDevelopmentArtifacts(ctx), local()
				if bound && (!errors.Is(startup, core.ErrDenied) || !errors.Is(admission, core.ErrDenied)) {
					t.Fatalf("bound database admitted: startup %v, admission %v", startup, admission)
				}
				if !bound && (startup != nil || admission != nil) {
					t.Fatalf("unbound positive control: startup %v, admission %v", startup, admission)
				}
			})
		}
	}
}

// A pending publication row of the removed S3 store keeps its storage charge.
func TestLegacyPendingPublicationStaysCharged(t *testing.T) {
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
	artifactSetup(t, s, k, "a")
	// The local owner of the action goes; a 13-byte S3 publication row takes its place.
	if _, e := s.pool.Exec(ctx, `DELETE FROM local_artifact_owners`); e != nil {
		t.Fatal(e)
	}
	if _, e := s.pool.Exec(ctx, `INSERT INTO artifact_publications(org,run,agent,action,object_key,digest,size,content,activation,proposal_digest,state,dispatched) SELECT org,run,agent,action,'legacy-key','digest',13,convert_to('{"answer":42}','UTF8'),'{}','digest','dispatched',true FROM proposed_actions WHERE org=$1 AND run=$2`, k.OrganizationID, k.ExperimentID); e != nil {
		t.Fatal(e)
	}
	registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "artifact", FromEvent: true, MediaType: "application/json"}}})
	if _, e := s.AppendEvent(ctx, k, "b", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`1`)}); e != nil {
		t.Fatal(e)
	}
	n, e := s.NextInput(ctx, activationFor(k, "b", 1))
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
		t.Fatal("one byte over admitted", e)
	}
	var count int
	if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_decisions WHERE agent='b'`).Scan(&count); e != nil || count != 0 {
		t.Fatal("uncharged staging", count, e)
	}
}
