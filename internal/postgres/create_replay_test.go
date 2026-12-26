package postgres

import (
	"context"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"sync"
	"testing"
	"time"
)

// createdOnce witnesses the single durable creation event across retries.
func createdOnce(ctx context.Context, t *testing.T, s *Store, k core.Scope) {
	t.Helper()
	var created int
	if e := s.pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE org=$1 AND run=$2 AND kind='created'`, k.OrganizationID, k.ExperimentID).Scan(&created); e != nil || created != 1 {
		t.Fatalf("a replay must not write: %d created events, want 1: %v", created, e)
	}
}

// An identical repeat of a create is a replay. It returns the stored run.
func TestCreateReplayReturnsStoredRun(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	b := core.Budget{Tokens: 10, Micros: 100}
	first, e := s.Create(ctx, k, b)
	if e != nil {
		t.Fatal(e)
	}
	if again, e := s.Create(ctx, k, b); e != nil || again != first {
		t.Fatalf("identical create: got %+v %v, want the stored run", again, e)
	}
	if again, e := s.CreateExecution(ctx, k, b, execution.DefaultLimits()); e != nil || again != first {
		t.Fatalf("create with the default limits as explicit limits: got %+v %v, want the stored run", again, e)
	}
	createdOnce(ctx, t, s, k)
	if _, e = s.Create(ctx, k, core.Budget{Tokens: 11, Micros: 100}); !errors.Is(e, core.ErrConflict) {
		t.Fatalf("create with another budget: got %v, want a conflict", e)
	}
	limits := execution.DefaultLimits()
	limits.DurationSeconds++
	if _, e = s.CreateExecution(ctx, k, b, limits); !errors.Is(e, core.ErrConflict) {
		t.Fatalf("create with other limits: got %v, want a conflict", e)
	}
	if _, e = s.Accept(ctx, k, core.Command{OperationID: "op", IdempotencyKey: "key", Kind: core.CommandUpdate, ExpectedRevision: 1, Payload: []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)}); e != nil {
		t.Fatal(e)
	}
	if again, e := s.Create(ctx, k, b); e != nil || again.Revision != 2 {
		t.Fatalf("replay after a command: got %+v %v, want the current state at revision 2", again, e)
	}
	createdOnce(ctx, t, s, k)
}

func createFixture(t *testing.T, test func(*testing.T, *Store, string)) {
	s, scoped := database(t)
	test(t, s, scoped)
}

type created struct {
	x core.Experiment
	e error
}

// A retry can start while the first create is in its commit. Its lookup does not see the row of the first create.
// It then waits for the first create and gets the unique violation.
// It must return the stored run and must not report that error.
func TestCreateReplayMeetsConcurrentCreate(t *testing.T) {
	createFixture(t, func(t *testing.T, s *Store, scoped string) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		holder, key := commitHold(ctx, t, s)
		name := fmt.Sprintf("create-retry-%d", time.Now().UnixNano())
		retry, e := openCapped(ctx, urlWith(t, scoped, "application_name", name), 1)
		if e != nil {
			t.Fatal(e)
		}
		defer retry.Close()
		bindFixtureRecovery(t, retry)
		k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
		b := core.Budget{Tokens: 10, Micros: 100}
		create := func(s *Store) chan created {
			done := make(chan created, 1)
			go func() { x, e := s.Create(ctx, k, b); done <- created{x, e} }()
			return done
		}
		until := func(what, query string, argument any) {
			t.Helper()
			for n := 0; n != 1; time.Sleep(20 * time.Millisecond) {
				if e := holder.QueryRow(ctx, query, argument).Scan(&n); e != nil {
					t.Fatalf("%s: %v", what, e)
				}
			}
		}
		if _, e = holder.Exec(ctx, `SELECT pg_advisory_lock($1)`, key); e != nil {
			t.Fatal(e)
		}
		first := create(s)
		until("the first create waits in COMMIT", advisoryWaiters, key)
		second := create(retry)
		until("the retry waits for the first create", `SELECT count(*) FROM pg_stat_activity WHERE application_name=$1 AND wait_event_type='Lock'`, name)
		if _, e = holder.Exec(ctx, `SELECT pg_advisory_unlock($1)`, key); e != nil {
			t.Fatal(e)
		}
		a, r := <-first, <-second
		if a.e != nil {
			t.Fatal(a.e)
		}
		if r.e != nil || r.x != a.x {
			t.Fatalf("retry that met the commit of the first create: got %+v %v, want the stored run", r.x, r.e)
		}
		createdOnce(ctx, t, s, k)
	})
}

// Two creates of one run at the same time. Two identical creates must both return the run.
// Of two creates with different budgets, one must fail.
func TestCreateReplayTwoAtTheSameTime(t *testing.T) {
	createFixture(t, func(t *testing.T, s *Store, _ string) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		pair := func(k core.Scope, budgets [2]core.Budget) (got [2]created) {
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i := range got {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					got[i].x, got[i].e = s.Create(ctx, k, budgets[i])
				}()
			}
			close(start)
			wg.Wait()
			return
		}
		b, other := core.Budget{Tokens: 10, Micros: 100}, core.Budget{Tokens: 11, Micros: 100}
		refusal := core.ErrConflict
		for round := range 25 {
			k := core.Scope{OrganizationID: fmt.Sprintf("same-%d", round), ExperimentID: "run"}
			got := pair(k, [2]core.Budget{b, b})
			if got[0].e != nil || got[1].e != nil || got[0].x != got[1].x {
				t.Fatalf("round %d, two identical creates: got %+v %v and %+v %v, want the same run two times", round, got[0].x, got[0].e, got[1].x, got[1].e)
			}
			createdOnce(ctx, t, s, k)
			k.OrganizationID = fmt.Sprintf("different-%d", round)
			got = pair(k, [2]core.Budget{b, other})
			if got[0].e == nil {
				got[0], got[1] = got[1], got[0]
			}
			if !errors.Is(got[0].e, refusal) || got[1].e != nil {
				t.Fatalf("round %d, two creates with different budgets: got %v and %v, want %v and one run", round, got[0].e, got[1].e, refusal)
			}
			createdOnce(ctx, t, s, k)
		}
	})
}

// A run that is closed for retention admits no mutation. A repeat of its create is a conflict, as before.
func TestCreateReplayStopsAtRetentionClose(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	fenceRetention(t, s, k)
	if x, e := s.Create(ctx, k, core.Budget{}); e != nil || !x.Fenced {
		t.Fatalf("replay for an open run with a fence: got %+v %v, want the stored run", x, e)
	}
	if _, e := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); e != nil {
		t.Fatal(e)
	}
	drainRetention(t, s, k, "closed")
	if x, e := s.Create(ctx, k, core.Budget{}); !errors.Is(e, core.ErrConflict) {
		t.Fatalf("create for a run that is closed for retention: got %+v %v, want a conflict", x, e)
	}
}

// A replay needs the route and the recovery scope that a create binds.
// Without them the caller cannot use the run, and the create keeps its conflict.
func TestCreateReplayNeedsRouteAndRecoveryScope(t *testing.T) {
	s, scoped := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	k := core.Scope{OrganizationID: "org", ExperimentID: "restore-run"}
	b := core.Budget{Tokens: 1}
	if _, e := s.Create(ctx, k, b); e != nil {
		t.Fatal(e)
	}
	for _, v := range []struct {
		name, cell string
		generation uint64
	}{{"another cell", "other-cell", 1}, {"another routing generation", "local", 2}} {
		other, e := OpenForCell(ctx, scoped, v.cell, v.generation)
		if e != nil {
			t.Fatal(e)
		}
		bindFixtureRecovery(t, other)
		_, e = other.Create(ctx, k, b)
		other.Close()
		if !errors.Is(e, core.ErrConflict) {
			t.Errorf("identical create through a store of %s: got %v, want a conflict", v.name, e)
		}
	}
	// A restore gives a new admission namespace. The stored run has the scope of the time before the restore,
	// and its ID also has the prefix of the new namespace.
	if _, e := s.pool.Exec(ctx, `UPDATE recovery_authority SET admission_namespace='restore' WHERE singleton`); e != nil {
		t.Fatal(e)
	}
	a := fixtureActivation()
	a.Namespace = "restore"
	if e := s.ConfigureRecovery(ctx, a); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Create(ctx, k, b); !errors.Is(e, core.ErrConflict) {
		t.Errorf("identical create of a run with the recovery scope of the time before a restore: got %v, want a conflict", e)
	}
	createdOnce(ctx, t, s, k)
	// A run of the new namespace still has its replay.
	fresh := core.Scope{OrganizationID: "org", ExperimentID: "restore-new"}
	if _, e := s.Create(ctx, fresh, b); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Create(ctx, fresh, b); e != nil {
		t.Errorf("identical create of a run of the current recovery scope: got %v, want the stored run", e)
	}
}
