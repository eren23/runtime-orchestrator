package postgres

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"testing"
	"time"
)

func TestProgressRegistrationDurablySelectsWorkflow(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{Micros: 100}); e != nil {
		t.Fatal(e)
	}
	for _, v := range []int{0, 1} {
		id := []string{"old", "new"}[v]
		r := execution.Registration{Version: 1, ProgressVersion: v, OperationID: id, IdempotencyKey: id, ExpectedRevision: 1, AgentID: id, Program: program.Script{Version: "scripted/v1", CopyEvent: true}, InitialState: []byte(` {}`)}
		if _, e := s.RegisterAgent(ctx, k, r); e != nil {
			t.Fatal(e)
		}
		if _, e := s.AppendEvent(ctx, k, id, execution.Submission{Version: 1, EventID: "event", Kind: "start", ExpectedRevision: 1, Data: []byte(` {}`)}); e != nil {
			t.Fatal(e)
		}
		var raw []byte
		if e := s.pool.QueryRow(ctx, `SELECT intent FROM agent_activations WHERE agent=$1`, id).Scan(&raw); e != nil {
			t.Fatal(e)
		}
		var a execution.Activation
		if json.Unmarshal(raw, &a) != nil || a.ProgressVersion != v || a.Validate() != nil {
			t.Fatal(string(raw))
		}
		n, e := s.NextInput(ctx, a)
		if e != nil || n.Closed {
			t.Fatal(n, e)
		}
		if v == 1 {
			wrong := a
			wrong.ProgressVersion = 0
			wrong.Seal()
			if _, e = s.NextInput(ctx, wrong); e == nil {
				t.Fatal("version changed")
			}
		}
		r.ProgressVersion = 1 - v
		if _, e = s.RegisterAgent(ctx, k, r); e == nil {
			t.Fatal("registration reinterpreted")
		}
		r.OperationID = id + "-other"
		r.IdempotencyKey = r.OperationID
		if _, e = s.RegisterAgent(ctx, k, r); e == nil {
			t.Fatal("second registration changed fixed protocol")
		}
	}
}
func TestProgressPendingObjectIdentity(t *testing.T) {
	p := runtimewire.Placement{Binding: runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "x"}, InputDigest: "d"}
	prior := runtimewire.Object{Binding: p.Binding, InputDigest: p.InputDigest, Pending: true}
	prior.Binding.UID = "u"
	next := prior
	if !pendingObjectMatches(p, prior, next) {
		t.Fatal("same pending identity rejected")
	}
	next.Binding.UID = "replacement"
	if pendingObjectMatches(p, prior, next) {
		t.Fatal("UID replacement adopted")
	}
	next = prior
	next.Binding.Run = "foreign"
	if pendingObjectMatches(p, prior, next) {
		t.Fatal("foreign pending adopted")
	}
}
func TestProgressRuntimeDeadlinesNeverUseChildWindowForStartup(t *testing.T) {
	now := time.Now().UTC()
	p := runtimewire.Pool{ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15}
	placement := progressPlacement(runtimewire.Placement{Pool: p}, now, now.Add(600*time.Second))
	if placement.ProvisionDeadline == nil || !placement.ProvisionDeadline.Equal(now.Add(60*time.Second)) || !placement.Deadline.Equal(now.Add(75*time.Second)) {
		t.Fatal(placement)
	}
	short := progressPlacement(runtimewire.Placement{Pool: p}, now, now.Add(20*time.Second))
	if !short.ProvisionDeadline.Equal(short.Deadline) || !short.Deadline.Equal(now.Add(20*time.Second)) {
		t.Fatal(short)
	}
}

func TestProgressDeadlineUsesConfiguredGrant(t *testing.T) {
	for _, seconds := range []int64{20, 1200} {
		t.Run(time.Duration(seconds*time.Second.Nanoseconds()).String(), func(t *testing.T) {
			s, _ := database(t)
			ctx := context.Background()
			k := core.Scope{OrganizationID: "org", ExperimentID: "configured"}
			limits := execution.DefaultLimits()
			limits.DurationSeconds = seconds
			if _, e := s.CreateExecution(ctx, k, core.Budget{Micros: 10}, limits); e != nil {
				t.Fatal(e)
			}
			a := registerProgress(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
			if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", Kind: "start", ExpectedRevision: 1, Data: []byte(`{}`)}); e != nil {
				t.Fatal(e)
			}
			n, e := s.NextInput(ctx, a)
			if e != nil {
				t.Fatal(e)
			}
			tx, e := s.pool.Begin(ctx)
			if e != nil {
				t.Fatal(e)
			}
			defer tx.Rollback(ctx)
			_, want, ok, e := stepGrant(ctx, tx, k, "a", n.Input.DecisionID)
			if e != nil || !ok {
				t.Fatal(ok, e)
			}
			got, e := progressTrialDeadline(ctx, tx, k, "a", n.Input.DecisionID)
			if e != nil || !got.Equal(want) {
				t.Fatal("configured deadline silently shortened", got, want, e)
			}
		})
	}
}

func TestProgressReadyRequiresBootAndExecutionIdentity(t *testing.T) {
	p := runtimewire.Placement{Binding: runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "x"}, InputDigest: "digest"}
	o := runtimewire.Object{Binding: p.Binding, InputDigest: p.InputDigest, RunnerURL: "https://runner"}
	o.Binding.UID = "uid"
	o.Binding.PhysicalUID = "pod"
	o.Binding.Incarnation = "incarnation"
	if progressObjectReady(p, o) {
		t.Fatal("unbound boot admitted")
	}
	o.Binding.BootID = "boot"
	o.ExecutionIdentity = "container"
	if !progressObjectReady(p, o) {
		t.Fatal("bound boot rejected")
	}
}
