package postgres

import (
	"context"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"net"
	urlpkg "net/url"
	"os"
	"testing"
	"time"
)

// urlWith returns the URL with the given pairs of query parameter and value.
func urlWith(t *testing.T, url string, pairs ...string) string {
	t.Helper()
	u, e := urlpkg.Parse(url)
	if e != nil {
		t.Fatal(e)
	}
	q := u.Query()
	for i := 0; i < len(pairs); i += 2 {
		q.Set(pairs[i], pairs[i+1])
	}
	u.RawQuery = q.Encode()
	return u.String()
}

const advisoryWaiters = `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND NOT granted AND (classid::bigint<<32)|objid::bigint=$1`

// commitHold makes each INSERT into experiments and admission_configuration wait inside COMMIT.
// A deferred constraint trigger runs inside COMMIT. It waits for the advisory lock of the returned key.
// The returned connection takes and frees that lock.
func commitHold(ctx context.Context, t *testing.T, s *Store) (*pgxpool.Conn, int64) {
	t.Helper()
	key := time.Now().UnixNano()
	if _, e := s.pool.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION hold_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_advisory_xact_lock(%d); RETURN NULL; END $$;
CREATE CONSTRAINT TRIGGER hold_commit AFTER INSERT ON experiments DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_commit();
CREATE CONSTRAINT TRIGGER hold_commit AFTER INSERT ON admission_configuration DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION hold_commit()`, key)); e != nil {
		t.Fatal(e)
	}
	holder, e := s.pool.Acquire(ctx)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(holder.Release)
	return holder, key
}

// The context of the caller must not end a commit that the database holds.
func TestCommitHeldByLockIsNotCancelledByCaller(t *testing.T) {
	s, _ := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	holder, key := commitHold(ctx, t, s)
	// held runs a write whose context ends while its commit waits for the lock. It returns the result of the write.
	held := func(write func(context.Context) error) error {
		t.Helper()
		if _, e := holder.Exec(ctx, `SELECT pg_advisory_lock($1)`, key); e != nil {
			t.Fatal(e)
		}
		caller, leave := context.WithCancel(ctx)
		defer leave()
		done := make(chan error, 1)
		go func() { done <- write(caller) }()
		for waiters := 0; waiters != 1; time.Sleep(20 * time.Millisecond) {
			if e := holder.QueryRow(ctx, advisoryWaiters, key).Scan(&waiters); e != nil {
				t.Fatal("the commit did not wait for the lock: ", e)
			}
		}
		// The caller leaves only after the commit waits, so a slow host cannot end an earlier statement.
		leave()
		time.Sleep(time.Second) // a cancel request of the client needs time to arrive
		if _, e := holder.Exec(ctx, `SELECT pg_advisory_unlock($1)`, key); e != nil {
			t.Fatal(e)
		}
		select {
		case e := <-done:
			return e
		case <-ctx.Done():
			t.Fatal("the write did not return after the lock was free")
			return nil
		}
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	if e := held(func(c context.Context) error { _, e := s.Create(c, k, core.Budget{Tokens: 1}); return e }); e != nil {
		t.Errorf("create whose caller left during COMMIT: %v", e)
	}
	if _, e := s.Get(ctx, k); e != nil {
		t.Errorf("the run of a COMMIT that the database held is absent after the caller left: %v", e)
	}
	// ConfigureAdmission reads after its write, so its own result is the ended context. The row is the evidence.
	held(func(c context.Context) error { return s.ConfigureAdmission(c, 5) })
	var agents int64
	if e := s.pool.QueryRow(ctx, `SELECT max_agents FROM admission_configuration WHERE singleton`).Scan(&agents); e != nil || agents != 5 {
		t.Errorf("the row of an autocommit write that the database held is absent after the caller left: %d %v", agents, e)
	}
}

// An autocommit write does not obey its caller, so the server must bound its wait for a row lock.
func TestCommitLockWaitOfAutocommitWriteIsBounded(t *testing.T) {
	fixture, scoped := database(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// A lock_timeout in the URL wins, as a parameter and in the options. pgx keeps a `+` of the query, so the space is %20.
	// The name deadlock_timeout contains the name lock_timeout. It must not switch the bound off.
	for _, v := range [][2]string{{"lock_timeout=1500ms", "1500ms"}, {"options=-c%20lock_timeout%3D1500ms", "1500ms"}, {"options=-c%20deadlock_timeout%3D2s", "10s"}} {
		o, e := openCapped(ctx, scoped+"&"+v[0], 1)
		if e != nil {
			t.Fatal(e)
		}
		var got string
		e = o.pool.QueryRow(ctx, `SHOW lock_timeout`).Scan(&got)
		o.Close()
		if e != nil || got != v[1] {
			t.Fatalf("lock_timeout with %s in the URL: got %q %v, want %s", v[0], got, e, v[1])
		}
	}
	// The holder inserts the row and does not commit. Each other INSERT of that row waits for the holder.
	const insert = `INSERT INTO admission_configuration(singleton,max_agents) VALUES(true,7) ON CONFLICT DO NOTHING`
	holder, e := fixture.pool.Begin(ctx)
	if e != nil {
		t.Fatal(e)
	}
	defer holder.Rollback(context.WithoutCancel(ctx))
	if _, e = holder.Exec(ctx, insert); e != nil {
		t.Fatal(e)
	}
	// A statement inside an explicit transaction still obeys its caller. The server gets no cancel request (noCancelConn),
	// so the statement keeps its backend and its pool slot until the lock timeout of the server. That is 1.5 s here.
	quick, e := openCapped(ctx, scoped+"&lock_timeout=1500ms", 1)
	if e != nil {
		t.Fatal(e)
	}
	defer quick.Close()
	tx, e := quick.pool.Begin(ctx)
	if e != nil {
		t.Fatal(e)
	}
	short, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	start := time.Now()
	_, e = tx.Exec(short, insert)
	stop()
	tx.Rollback(context.WithoutCancel(ctx))
	if e == nil || time.Since(start) > 3*time.Second {
		t.Fatalf("statement in a transaction with a 500 ms context: got %v after %s, want an error after 500 ms", e, time.Since(start).Round(time.Millisecond))
	}
	short, stop = context.WithTimeout(ctx, 5*time.Second)
	e = quick.Ready(short)
	stop()
	if e != nil {
		t.Fatalf("the pool slot of a statement that lost its caller is not free after the lock timeout: %v", e)
	}
	t.Logf("the pool slot of a statement that lost its caller was free %s after the start of the statement", time.Since(start).Round(time.Millisecond))
	// One slot, as the maintenance lane has.
	s, e := openCapped(ctx, scoped, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	// An autocommit write continues after its caller cancels. The lock timeout of the server must end its wait.
	short, stop = context.WithTimeout(ctx, 500*time.Millisecond)
	defer stop()
	done := make(chan error, 1)
	start = time.Now()
	go func() { done <- s.ConfigureAdmission(short, 7) }()
	select {
	case e = <-done:
	case <-time.After(15 * time.Second):
		holder.Rollback(context.WithoutCancel(ctx))
		<-done
		t.Fatal("an autocommit write still waited for a row lock after 15 s, and it held the only pool slot")
	}
	elapsed := time.Since(start).Round(time.Millisecond)
	var refused *pgconn.PgError
	if !errors.As(e, &refused) || refused.Code != "55P03" || elapsed < 9*time.Second || elapsed > 13*time.Second {
		t.Fatalf("autocommit write behind a row lock: got %v after %s, want lock_not_available (55P03) after 10 s", e, elapsed)
	}
	// 55P03 gets no class of its own. The context error of a cancelled wait had none too:
	// the API answers 503 `unavailable`, and an activity tries again.
	if mapped := dbError(e); mapped != e {
		t.Fatalf("lock_not_available must stay an unclassified error: got %v", mapped)
	}
	// The holder still has the lock, and the only slot is free again.
	short, stop = context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if e = s.Ready(short); e != nil {
		t.Fatalf("the pool slot is not free after the lock timeout: %v", e)
	}
}

const (
	syncWaiters = `SELECT count(*) FROM pg_stat_activity WHERE application_name=$1 AND wait_event='SyncRep'`
	syncEnd     = `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name=$1`
)

// syncDatabase is database on the server that has a synchronous standby name and no standby.
// A commit with synchronous_commit=on waits there. The fixture commits with synchronous_commit=local,
// so the schema, Migrate and the cleanup do not wait.
// A run without ORCHESTRATOR_TEST_POSTGRES_URL uses no service, so it also skips these tests.
func syncDatabase(t *testing.T) (*Store, string) {
	t.Helper()
	url := os.Getenv("ORCHESTRATOR_TEST_SYNC_POSTGRES_URL")
	if url == "" || os.Getenv("ORCHESTRATOR_TEST_POSTGRES_URL") == "" {
		t.Skip("ORCHESTRATOR_TEST_SYNC_POSTGRES_URL or ORCHESTRATOR_TEST_POSTGRES_URL absent: commit wait for a synchronous standby not verified")
	}
	t.Setenv("ORCHESTRATOR_TEST_POSTGRES_URL", urlWith(t, url, "synchronous_commit", "local"))
	return database(t)
}

// The product must not cancel the wait of a commit for a synchronous standby.
func TestCommitWaitIsNotCancelledByCaller(t *testing.T) {
	fixture, scoped := syncDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	name := fmt.Sprintf("commit-wait-%d", time.Now().UnixNano())
	// The lock_timeout is far below the waits of this test: it must not end the wait of a commit for a standby.
	s, e := openCapped(ctx, urlWith(t, scoped, "synchronous_commit", "on", "application_name", name, "lock_timeout", "200ms"), 2)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, s)
	end := func() {
		if _, e := fixture.pool.Exec(context.WithoutCancel(ctx), syncEnd, name); e != nil {
			t.Error(e)
		}
	}
	// Close waits for each connection, and a commit waits until its backend ends.
	defer func() { end(); s.Close() }()
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	stored := core.Scope{OrganizationID: "org", ExperimentID: "stored"}
	if _, e = fixture.Create(ctx, stored, core.Budget{Tokens: 1}); e != nil {
		t.Fatal(e)
	}
	for _, v := range []struct {
		name  string
		write func(context.Context) error
		// absent reports whether other sessions cannot see the write.
		absent func() bool
	}{
		{"create", func(c context.Context) error { _, e := s.Create(c, k, core.Budget{Tokens: 1}); return e }, func() bool {
			_, e := fixture.Get(ctx, k)
			return errors.Is(e, core.ErrNotFound)
		}},
		// The value 1000 keeps the creates of the later cases valid: the row is visible after the end of the backend.
		{"autocommit write", func(c context.Context) error { return s.ConfigureAdmission(c, 1000) }, func() bool {
			var n int
			return fixture.pool.QueryRow(ctx, `SELECT count(*) FROM admission_configuration`).Scan(&n) == nil && n == 0
		}},
		// The answer to the replay of a create must not come before a standby has the run.
		{"replay of a create", func(c context.Context) error { _, e := s.Create(c, stored, core.Budget{Tokens: 1}); return e }, func() bool { return true }},
		// The replay only takes FOR SHARE locks. This case shows that such a transaction waits at its commit.
		{"transaction that only takes FOR SHARE", func(c context.Context) error {
			tx, e := s.pool.Begin(c)
			if e != nil {
				return e
			}
			defer tx.Rollback(context.WithoutCancel(c))
			if _, e = tx.Exec(c, `SELECT 1 FROM recovery_authority WHERE singleton FOR SHARE`); e != nil {
				return e
			}
			return tx.Commit(c)
		}, func() bool { return true }},
	} {
		t.Run(v.name, func(t *testing.T) {
			caller, leave := context.WithCancel(ctx)
			defer leave()
			done := make(chan error, 1)
			go func() { done <- v.write(caller) }()
			count := func() (n int) {
				if e := fixture.pool.QueryRow(ctx, syncWaiters, name).Scan(&n); e != nil {
					t.Fatal(e)
				}
				return
			}
			for count() != 1 {
				select {
				case e := <-done:
					t.Fatalf("the write returned, and its commit did not wait for a synchronous standby: %v", e)
				default:
				}
				if ctx.Err() != nil {
					t.Fatal("the commit did not wait for a synchronous standby")
				}
				time.Sleep(20 * time.Millisecond)
			}
			// The caller leaves only after the commit waits, so a slow host cannot end an earlier statement.
			leave()
			time.Sleep(time.Second) // a cancel request of the client needs time to arrive
			select {
			case e := <-done:
				t.Errorf("the write returned before a standby confirmed its commit: %v", e)
			default:
			}
			if n := count(); n != 1 {
				t.Errorf("commits that wait for a standby after the caller left: got %d want 1", n)
			}
			if !v.absent() {
				t.Error("other sessions see a write that no standby confirmed")
			}
			// The end of the backend is the clean stop. The database then decides, and the caller gets an error.
			end()
			if t.Failed() {
				return
			}
			select {
			case e := <-done:
				if e == nil {
					t.Error("the write reported success, and no standby confirmed its commit")
				}
			case <-ctx.Done():
				t.Fatal("the write did not return after the end of its backend")
			}
		})
	}
}

// pgx sends a cancel request after each connection error. That request must not get to the server,
// because it ends the wait of a commit for a synchronous standby.
func TestCommitWaitIsNotCancelledByBrokenConnection(t *testing.T) {
	fixture, scoped := syncDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// The store connects through a relay. The relay can break each connection while the server stays in reach.
	u, e := urlpkg.Parse(scoped)
	if e != nil {
		t.Fatal(e)
	}
	listener, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	f := forward(listener, u.Host)
	defer f.close()
	u.Host = listener.Addr().String()
	name := fmt.Sprintf("commit-wait-%d", time.Now().UnixNano())
	s, e := openCapped(ctx, urlWith(t, u.String(), "synchronous_commit", "on", "application_name", name), 2)
	if e != nil {
		t.Fatal(e)
	}
	bindFixtureRecovery(t, s)
	// Close waits for each connection, and a commit waits until its backend ends.
	defer func() { fixture.pool.Exec(context.WithoutCancel(ctx), syncEnd, name); s.Close() }()
	count := func() (n int) {
		if e := fixture.pool.QueryRow(ctx, syncWaiters, name).Scan(&n); e != nil {
			t.Fatal(e)
		}
		return
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "run"}
	done := make(chan error, 1)
	go func() { _, e := s.Create(ctx, k, core.Budget{Tokens: 1}); done <- e }()
	for count() != 1 {
		select {
		case e := <-done:
			t.Fatalf("the create returned, and its commit did not wait for a synchronous standby: %v", e)
		default:
		}
		time.Sleep(20 * time.Millisecond)
	}
	// The relay keeps its listener, so a cancel request to the address of the broken connection gets to the server.
	f.mu.Lock()
	for _, c := range f.conns {
		c.Close()
	}
	f.mu.Unlock()
	select {
	case e := <-done:
		if e == nil {
			t.Error("the create reported success, and no standby confirmed its commit")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the create did not return after its connection broke")
	}
	time.Sleep(2 * time.Second) // a cancel request of the client needs time to arrive
	if n := count(); n != 1 {
		t.Errorf("commits that wait for a standby after the connection broke: got %d want 1", n)
	}
	if _, e := fixture.Get(ctx, k); !errors.Is(e, core.ErrNotFound) {
		t.Errorf("other sessions see a run that no standby confirmed: %v", e)
	}
}
