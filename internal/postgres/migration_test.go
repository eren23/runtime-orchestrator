package postgres

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
)

// Refusing an old plane must precede DDL so a rollback to its old binary keeps
// the runtime row shape. A separate SQL connection witnesses both omissions.
// The schema is disposable and cleaned up independently of the test verdict.
func TestMigrateRefusesOldDatabaseBeforeDDL(t *testing.T) {
	dsn := os.Getenv("ORCHESTRATOR_TEST_POSTGRES_URL")
	if dsn == "" {
		t.Skip("ORCHESTRATOR_TEST_POSTGRES_URL absent: real PostgreSQL not verified")
	}
	ctx := slotContext(t)
	admin := slotWitness(t, ctx, dsn)
	name := fmt.Sprintf("old_plane_%d", time.Now().UnixNano())
	if _, e := admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{name}.Sanitize()); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, e := admin.Exec(c, "DROP SCHEMA "+pgx.Identifier{name}.Sanitize()+" CASCADE"); e != nil {
			t.Error(e)
		}
	})
	u, e := url.Parse(dsn)
	if e != nil {
		t.Fatal(e)
	}
	q := u.Query()
	q.Set("search_path", name)
	u.RawQuery = q.Encode()
	w := slotWitness(t, ctx, u.String())
	// These old table definitions have neither released nor slim_schema.
	if _, e = w.Exec(ctx, schema); e != nil {
		t.Fatal(e)
	}
	s, e := Open(ctx, u.String())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(s.Close)
	if e = s.Migrate(ctx); !errors.Is(e, core.ErrDenied) {
		t.Errorf("old database migration: got %v, want ErrDenied", e)
	}
	var released, marker bool
	if e = w.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name='runtime_attempts' AND column_name='released'), to_regclass(format('%I.%I',current_schema(),'slim_schema')) IS NOT NULL`).Scan(&released, &marker); e != nil {
		t.Fatal(e)
	}
	if released || marker {
		t.Fatalf("old database changed: released=%t slim_schema=%t", released, marker)
	}
}
