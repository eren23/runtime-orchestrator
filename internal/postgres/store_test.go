package postgres

import (
	"context"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/jackc/pgx/v5"
	"math"
	"math/rand/v2"
	urlpkg "net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func database(t *testing.T) (*Store, string) { return databaseAtStage(t, nil) }

// The schemas of all tests have more than 100,000 files. While a slow disk writes them, a CREATE or a DROP can take many seconds.
const fixtureWait = 2 * time.Minute

// The stage callback exists only in this test fixture to exercise abrupt setup exits.
func databaseAtStage(t *testing.T, stage func(string, *pgx.Conn, string, *Store)) (*Store, string) {
	t.Helper()
	url := os.Getenv("ORCHESTRATOR_TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("ORCHESTRATOR_TEST_POSTGRES_URL absent: real PostgreSQL not verified")
	}
	ctx, cancel := context.WithTimeout(context.Background(), fixtureWait)
	t.Cleanup(cancel)
	conn, e := pgx.Connect(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), fixtureWait)
		defer cleanupCancel()
		if e := conn.Close(cleanupCtx); e != nil {
			t.Error(e)
		}
	})
	if stage != nil {
		stage("connected", conn, "", nil)
	}
	schema := fmt.Sprintf("test_%d_%d", time.Now().UnixNano(), rand.Uint32()) // Parallel tests can read the same time.
	if _, e = conn.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), fixtureWait)
		defer cleanupCancel()
		if _, e := conn.Exec(cleanupCtx, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); e != nil {
			t.Error(e)
		}
	})
	if stage != nil {
		stage("created", conn, schema, nil)
	}
	u, e := urlpkg.Parse(url)
	if e != nil {
		t.Fatal(e)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	scoped := u.String()
	s, e := Open(ctx, scoped)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(s.Close)
	if stage != nil {
		stage("opened", conn, schema, s)
	}
	var actualSchema string
	if e = s.pool.QueryRow(ctx, "SELECT current_schema()").Scan(&actualSchema); e != nil || actualSchema != schema {
		t.Fatalf("schema isolation: got %q want %q: %v", actualSchema, schema, e)
	}
	if e = s.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	if e = s.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	if e = s.InstallRecovery(ctx, recovery.Install{Activation: fixtureActivation(), ExpectedEpoch: 1, Mode: "new", Actor: "fixture", Reason: "isolated new test schema"}); e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, s)
	return s, scoped
}
func TestLedgerRestartLeasesAndFences(t *testing.T) {
	s, url := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{Tokens: 10, Micros: 100}); e != nil {
		t.Fatal(e)
	}
	q := core.EffectRequest{OperationID: "effect", ExpectedRevision: 1, Maximum: core.Budget{Tokens: 8, Micros: 80}, Payload: []byte("private")}
	if _, e := s.Reserve(ctx, k, q); e != nil {
		t.Fatal(e)
	}
	if e := s.Dispatch(ctx, k, "effect", 1); e != nil {
		t.Fatal(e)
	}
	if e := s.MarkUnknown(ctx, k, "effect"); e != nil {
		t.Fatal(e)
	}
	c := core.Command{OperationID: "cancel", IdempotencyKey: "key", Kind: core.CommandCancel, ExpectedRevision: 1, Payload: []byte(`{"reason":"private"}`)}
	receipt, e := s.Accept(ctx, k, c)
	if e != nil {
		t.Fatal(e)
	}
	s2, e := Open(ctx, url)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, s2)
	defer s2.Close()
	x, e := s2.Get(ctx, k)
	if e != nil || !x.Fenced || x.Reserved != q.Maximum {
		t.Fatal(x, e)
	}
	if _, e = s2.Reserve(ctx, k, core.EffectRequest{OperationID: "late", ExpectedRevision: 2}); !errors.Is(e, core.ErrDenied) {
		t.Fatal(e)
	}
	if e = s2.Advance(ctx, k, "cancel", core.Applied); e != nil {
		t.Fatal(e)
	}
	again, e := s2.Accept(ctx, k, c)
	if e != nil || again != receipt {
		t.Fatal(again, e)
	}
	c.Payload = []byte(`{}`)
	if _, e = s2.Accept(ctx, k, c); !errors.Is(e, core.ErrConflict) {
		t.Fatal(e)
	}
	now := time.Unix(100, 0)
	a, e := s.Claim(ctx, k, "a", now, time.Second)
	if e != nil {
		t.Fatal(e)
	}
	b, e := s2.Claim(ctx, k, "b", now.Add(time.Second), time.Second)
	if e != nil || b.Generation == a.Generation {
		t.Fatal(b, e)
	}
	if e = s.Ack(ctx, k, a, now.Add(time.Second)); !errors.Is(e, core.ErrConflict) {
		t.Fatal(e)
	}
	if e = s.Ack(ctx, k, b, now); !errors.Is(e, core.ErrConflict) {
		t.Fatal(e)
	}
	forged := b
	forged.Until = now.Add(time.Hour)
	if e = s.Ack(ctx, k, forged, now.Add(2*time.Second)); !errors.Is(e, core.ErrConflict) {
		t.Fatal(e)
	}
	if e = s.Ack(ctx, k, b, now.Add(time.Second)); e != nil {
		t.Fatal(e)
	}
	if e = s.Settle(ctx, k, "effect", core.Succeeded, core.Budget{Tokens: 5, Micros: 50}); e != nil {
		t.Fatal(e)
	}
	x, e = s.Get(ctx, k)
	if e != nil || x.Reserved != (core.Budget{}) || x.Used != (core.Budget{Tokens: 5, Micros: 50}) {
		t.Fatal(x, e)
	}
	if _, e = s.Get(ctx, core.Scope{OrganizationID: "other", ExperimentID: "run"}); !errors.Is(e, core.ErrNotFound) {
		t.Fatal(e)
	}
}
func TestConcurrentReservationsAndDedup(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	s.Create(ctx, k, core.Budget{Tokens: 10, Micros: 100})
	var wg sync.WaitGroup
	var won atomic.Int32
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: fmt.Sprint(i), ExpectedRevision: 1, Maximum: core.Budget{Tokens: 1, Micros: 10}})
			if e == nil {
				won.Add(1)
			} else if !errors.Is(e, core.ErrExhausted) {
				t.Error(e)
			}
		}(i)
	}
	wg.Wait()
	if won.Load() != 10 {
		t.Fatal(won.Load())
	}
	c := core.Command{OperationID: "op", IdempotencyKey: "key", Kind: core.CommandUpdate, ExpectedRevision: 1, Payload: []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)}
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, e := s.Accept(ctx, k, c); e != nil {
				t.Error(e)
			}
		}()
	}
	wg.Wait()
	p, e := s.Events(ctx, k, core.PageRequest{Limit: 100})
	if e != nil || len(p.Items) != 12 {
		t.Fatal(len(p.Items), e)
	}
	scopes, e := s.ReadyScopes(ctx, time.Now(), 10)
	if e != nil || len(scopes) != 1 {
		t.Fatal(scopes, e)
	}
	scope, claim, e := s.ClaimNext(ctx, "worker", time.Now(), time.Second)
	if e != nil || scope != k || claim.OperationID != "op" {
		t.Fatal(scope, claim, e)
	}
}
func TestScopedPages(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	for _, id := range []string{"a", "b", "c"} {
		s.Create(ctx, core.Scope{OrganizationID: "org", ExperimentID: id}, core.Budget{})
	}
	p, e := s.List(ctx, "org", core.PageRequest{Limit: 2})
	if e != nil || len(p.Items) != 2 || p.Next == "" {
		t.Fatal(p, e)
	}
	if _, e = s.List(ctx, "other", core.PageRequest{Limit: 2, Cursor: p.Next}); !errors.Is(e, core.ErrInvalid) {
		t.Fatal(e)
	}
	p, e = s.List(ctx, "org", core.PageRequest{Limit: 2, Cursor: p.Next})
	if e != nil || len(p.Items) != 1 || p.Next != "" {
		t.Fatal(p, e)
	}
}

func TestAtomicRollbackAndBudgetBounds(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{Tokens: math.MaxInt64, Micros: math.MaxInt64}); e != nil {
		t.Fatal(e)
	}
	q := core.EffectRequest{OperationID: "max", ExpectedRevision: 1, Maximum: core.Budget{Tokens: math.MaxInt64, Micros: math.MaxInt64}}
	if _, e := s.Reserve(ctx, k, q); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: "extra", ExpectedRevision: 1, Maximum: core.Budget{Tokens: 1, Micros: 1}}); !errors.Is(e, core.ErrExhausted) {
		t.Fatal(e)
	}
	// An event insertion failure must roll the command, revision and outbox back.
	if _, e := s.pool.Exec(ctx, `ALTER TABLE events ADD CONSTRAINT reject_accept CHECK(kind <> 'accepted')`); e != nil {
		t.Fatal(e)
	}
	c := core.Command{OperationID: "op", IdempotencyKey: "key", Kind: core.CommandCancel, ExpectedRevision: 1}
	if _, e := s.Accept(ctx, k, c); e == nil {
		t.Fatal("expected injected event failure")
	}
	x, e := s.Get(ctx, k)
	if e != nil || x.Revision != 1 || x.Fenced {
		t.Fatal(x, e)
	}
	if _, e = s.Receipt(ctx, k, "op"); !errors.Is(e, core.ErrNotFound) {
		t.Fatal(e)
	}
	if _, e = s.pool.Exec(ctx, `ALTER TABLE events DROP CONSTRAINT reject_accept`); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Accept(ctx, k, c); e != nil {
		t.Fatal(e)
	}
	p, e := s.Events(ctx, k, core.PageRequest{Limit: 1})
	if e != nil || p.Next == "" {
		t.Fatal(p, e)
	}
	if _, e = s.Events(ctx, core.Scope{OrganizationID: "org", ExperimentID: "other"}, core.PageRequest{Limit: 1, Cursor: p.Next}); !errors.Is(e, core.ErrInvalid) && !errors.Is(e, core.ErrNotFound) {
		t.Fatal(e)
	}
}
func TestCancellationReservationDispatchRaces(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	for i := 0; i < 12; i++ {
		k := core.Scope{OrganizationID: "org", ExperimentID: fmt.Sprint(i)}
		if _, e := s.Create(ctx, k, core.Budget{Tokens: 10, Micros: 100}); e != nil {
			t.Fatal(e)
		}
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: "effect", ExpectedRevision: 1, Maximum: core.Budget{Tokens: 10, Micros: 100}})
			if e != nil && !errors.Is(e, core.ErrDenied) {
				t.Error(e)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			_, e := s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandRevoke, ExpectedRevision: 1})
			if e != nil {
				t.Error(e)
			}
		}()
		close(start)
		wg.Wait()
		if e := s.Dispatch(ctx, k, "effect", 2); !errors.Is(e, core.ErrDenied) {
			t.Fatal(e)
		}
	}
}
func TestReadinessAndCancelledContext(t *testing.T) {
	s, _ := database(t)
	if e := s.Ready(context.Background()); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, e := s.Create(ctx, core.Scope{OrganizationID: "org", ExperimentID: "run"}, core.Budget{}); e == nil {
		t.Fatal("cancelled write succeeded")
	}
}
func TestAckUnclaimedDeliveryIsConflict(t *testing.T) {
	s, _ := database(t)
	ctx := context.Background()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if _, e := s.Create(ctx, k, core.Budget{}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Accept(ctx, k, core.Command{OperationID: "op", IdempotencyKey: "key", Kind: core.CommandUpdate, ExpectedRevision: 1, Payload: []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)}); e != nil {
		t.Fatal(e)
	}
	if e := s.Ack(ctx, k, core.Claim{OperationID: "op", Owner: "forged"}, time.Now()); !errors.Is(e, core.ErrConflict) {
		t.Fatalf("unclaimed ack: %v", e)
	}
}

func TestFixtureCleansUpEarlySetupExit(t *testing.T) {
	endpoint := os.Getenv("ORCHESTRATOR_TEST_POSTGRES_URL")
	if endpoint == "" {
		t.Skip("ORCHESTRATOR_TEST_POSTGRES_URL absent: real PostgreSQL not verified")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	observer, e := pgx.Connect(ctx, endpoint)
	if e != nil {
		t.Fatal(e)
	}
	defer observer.Close(context.Background())
	for _, stop := range []string{"connected", "created", "opened"} {
		t.Run(stop, func(t *testing.T) {
			var savedConn *pgx.Conn
			var savedSchema string
			var savedStore *Store
			// Fallback cleanup removes only this test's exact resources on a regression.
			defer func() {
				if savedStore != nil {
					savedStore.Close()
				}
				if savedSchema != "" {
					_, e := observer.Exec(ctx, "DROP SCHEMA IF EXISTS "+pgx.Identifier{savedSchema}.Sanitize()+" CASCADE")
					if e != nil {
						t.Error(e)
					}
				}
				if savedConn != nil {
					savedConn.Close(context.Background())
				}
			}()
			t.Run("setup", func(t *testing.T) {
				defer func() {
					if p := recover(); p != "intentional setup exit" {
						t.Fatalf("unexpected setup exit: %v", p)
					}
				}()
				databaseAtStage(t, func(stage string, conn *pgx.Conn, schema string, s *Store) {
					if stage == stop {
						savedConn, savedSchema, savedStore = conn, schema, s
						panic("intentional setup exit")
					}
				})
			})
			if savedConn == nil || !savedConn.IsClosed() {
				t.Error("setup connection leaked")
			}
			if savedSchema != "" {
				var exists bool
				if e := observer.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1)", savedSchema).Scan(&exists); e != nil {
					t.Fatal(e)
				}
				if exists {
					t.Error("setup schema leaked", savedSchema)
				}
			}
		})
	}
}

func fixtureActivation() recovery.Activation {
	return recovery.Activation{Deployment: "local-fixture", Epoch: 1}
}
func bindFixtureRecovery(t *testing.T, s *Store) {
	t.Helper()
	if e := s.ConfigureRecovery(context.Background(), fixtureActivation()); e != nil {
		t.Fatal(e)
	}
}
