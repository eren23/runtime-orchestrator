package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/jackc/pgx/v5"
)

func burstProgress(t *testing.T, ctx context.Context, w *pgx.Conn) (int, int, int) {
	t.Helper()
	var pages, attempts, rows int
	err := w.QueryRow(ctx, `SELECT generation,attempts,(SELECT count(*) FROM retention_manifest WHERE table_index=15) FROM run_retention`).Scan(&pages, &attempts, &rows)
	if err != nil {
		t.Fatal(err)
	}
	return pages, attempts, rows
}

func checkBurstRows(t *testing.T, ctx context.Context, w *pgx.Conn) {
	t.Helper()
	var missing, eventCount, manifestCount int
	err := w.QueryRow(ctx, `SELECT count(*) FILTER(WHERE m.digest IS DISTINCT FROM encode(sha256(convert_to(row_to_json(e)::text,'UTF8')),'hex')),
 count(*), (SELECT count(*) FROM retention_manifest WHERE table_index=15)
 FROM events e LEFT JOIN retention_manifest m ON m.org=e.org AND m.run=e.run AND m.table_index=15 AND m.row_key=ARRAY[e.sequence::text]`).Scan(&missing, &eventCount, &manifestCount)
	if err != nil || missing != 0 || eventCount < 513 || manifestCount != eventCount {
		t.Fatal("Check the event rows and digests.", missing, eventCount, manifestCount, err)
	}
	t.Log("The witness verified all event digests.", eventCount)
}

func TestBoundedRetentionBurst(t *testing.T) {
	s, _ := database(t)
	ctx := closeContext(t)
	w := closeWitness(t, s)
	now := time.Now().UTC()
	s.retentionClock = func() time.Time { return now }
	k := core.Scope{OrganizationID: "test", ExperimentID: "burst"}
	if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	fenceRetention(t, s, k)
	closeExec(t, ctx, w, k, `INSERT INTO events(org,run,sequence,kind,operation)
 SELECT $1,$2,n,'fixture','item-'||n FROM generate_series(10000,10512) n`)
	if _, err := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); err != nil {
		t.Fatal(err)
	}
	// Refuse a row on the third event page. Keep the two committed pages.
	if _, err := w.Exec(ctx, `ALTER TABLE retention_manifest ADD CONSTRAINT refuse_page CHECK(table_index<>15 OR row_key[1]<>'10072')`); err != nil {
		t.Fatal(err)
	}
	tick := 0
	for ; tick < 22; tick++ {
		start := time.Now()
		err := s.DrainRetention(ctx)
		pages, attempts, rows := burstProgress(t, ctx, w)
		// The time bounds a tick, not a number of pages. A tick that stops after 16 pages closes 256 rows each second.
		if tick == 0 && pages <= 16 && time.Since(start) < time.Second {
			t.Fatalf("The first tick stopped after %d pages before its time ended.", pages)
		}
		if err != nil {
			if rows != 64 || attempts != 1 || pages != 18 {
				t.Fatal("Check the last committed page.", rows, attempts, pages, err)
			}
			closePhase(t, ctx, w, k, "closing")
			if err = s.DrainRetention(ctx); err != nil {
				t.Fatal(err)
			}
			if g, a, n := burstProgress(t, ctx, w); g != pages || a != attempts || n != rows {
				t.Fatal("The worker skipped the retry delay.")
			}
			break
		}
	}
	if tick >= 22 {
		t.Fatal("The test did not reach the third page.")
	}
	if _, err := w.Exec(ctx, `ALTER TABLE retention_manifest DROP CONSTRAINT refuse_page`); err != nil {
		t.Fatal(err)
	}
	now = now.Add(3 * time.Second)
	drainRetention(t, s, k, "closed")
	closePhase(t, ctx, w, k, "closed")
	checkBurstRows(t, ctx, w)
}

func TestRetentionBurstSlowPage(t *testing.T) {
	s, _ := database(t)
	ctx := closeContext(t)
	w := closeWitness(t, s)
	k := core.Scope{OrganizationID: "test", ExperimentID: "slow"}
	if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	fenceRetention(t, s, k)
	if _, err := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); err != nil {
		t.Fatal(err)
	}
	// A slow claim must finish its page. Leave the next one for a later tick.
	_, err := w.Exec(ctx, `CREATE FUNCTION pause_first_page() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN PERFORM pg_sleep(1.1); RETURN NEW; END $$;
 CREATE TRIGGER slow_page BEFORE UPDATE OF generation ON run_retention FOR EACH ROW
 WHEN (OLD.generation=0) EXECUTE FUNCTION pause_first_page()`)
	if err != nil {
		t.Fatal(err)
	}
	call, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if err = s.DrainRetention(call); err != nil {
		t.Fatal(err)
	}
	if g, a, _ := burstProgress(t, ctx, w); g != 1 || a != 0 {
		t.Fatal("Check the slow page.", g, a)
	}
	closePhase(t, ctx, w, k, "closing")
	drainRetention(t, s, k, "closed")
	closePhase(t, ctx, w, k, "closed")
}

func TestRetentionBurstWorkCount(t *testing.T) {
	s, _ := database(t)
	ctx := closeContext(t)
	w := closeWitness(t, s)
	k := core.Scope{OrganizationID: "test", ExperimentID: "work"}
	if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
		t.Fatal(err)
	}
	fenceRetention(t, s, k)
	closeExec(t, ctx, w, k, `INSERT INTO events(org,run,sequence,kind,operation)
 SELECT $1,$2,n,'fixture','item-'||n FROM generate_series(10000,10512) n`)
	if _, err := s.Accept(ctx, k, retentionCommand("close_for_retention", 2)); err != nil {
		t.Fatal(err)
	}
	prior := 0
	for tick := 1; tick <= 50; tick++ {
		if err := s.DrainRetention(ctx); err != nil {
			t.Fatal(err)
		}
		pages, attempts, _ := burstProgress(t, ctx, w)
		if pages <= prior || attempts != 0 {
			t.Fatal("Check the page count.", prior, pages, attempts)
		}
		prior = pages
		status, err := s.Retention(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		if status.Phase == "closed" {
			t.Log("Calls and committed pages", tick, pages)
			if pages != 44 || !status.ReplayAvailable {
				t.Fatal("Check the close receipt.", status)
			}
			checkBurstRows(t, ctx, w)
			if err := s.DrainRetention(ctx); err != nil {
				t.Fatal(err)
			}
			if g, _, _ := burstProgress(t, ctx, w); g != pages {
				t.Fatal("The worker selected a closed run.")
			}
			return
		}
	}
	t.Fatal("The run stayed open.")
}
