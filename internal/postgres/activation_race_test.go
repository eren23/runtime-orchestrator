package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"testing"
	"time"
)

func TestIdleAppendBothLockedOrders(t *testing.T) {
	for _, order := range []string{"append_first", "close_first"} {
		t.Run(order, func(t *testing.T) {
			s, _ := database(t)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			k := core.Scope{OrganizationID: "o", ExperimentID: "r"}
			s.Create(ctx, k, core.Budget{})
			registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true})
			event := execution.Submission{Version: 1, EventID: "one", Kind: "input", ExpectedRevision: 1, Data: json.RawMessage(`{}`)}
			s.AppendEvent(ctx, k, "a", event)
			a := activationFor(k, "a", 1)
			decide(t, s, a)
			barrier := int64(time.Now().UnixNano()%1000000000 + 1)
			holder, e := s.pool.Acquire(ctx)
			if e != nil {
				t.Fatal(e)
			}
			defer holder.Release()
			if _, e = holder.Exec(ctx, `SELECT pg_advisory_lock($1)`, barrier); e != nil {
				t.Fatal(e)
			}
			defer holder.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, barrier)
			condition := "NEW.next_sequence > OLD.next_sequence"
			if order == "close_first" {
				condition = "NEW.active_generation IS NULL AND OLD.active_generation IS NOT NULL"
			}
			_, e = s.pool.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION idle_barrier() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF %s THEN PERFORM pg_advisory_xact_lock(%d); END IF; RETURN NEW; END $$; CREATE TRIGGER idle_barrier BEFORE UPDATE ON agent_states FOR EACH ROW EXECUTE FUNCTION idle_barrier()`, condition, barrier))
			if e != nil {
				t.Fatal(e)
			}
			type result struct {
				next    execution.Next
				receipt execution.Receipt
				err     error
			}
			appended := make(chan result, 1)
			closed := make(chan result, 1)
			appendCall := func() {
				event.EventID = "two"
				r, e := s.AppendEvent(ctx, k, "a", event)
				appended <- result{receipt: r, err: e}
			}
			closeCall := func() { n, e := s.NextInput(ctx, a); closed <- result{next: n, err: e} }
			if order == "append_first" {
				go appendCall()
			} else {
				go closeCall()
			}
			for {
				var waiting bool
				e = s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted AND objid=$1)`, barrier).Scan(&waiting)
				if e != nil {
					t.Fatal(e)
				}
				if waiting {
					break
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(5 * time.Millisecond):
				}
			}
			// The trigger barrier proves the first production transaction owns the agent
			// row. The other production operation cannot pass its final lock/check.
			if order == "append_first" {
				go closeCall()
			} else {
				go appendCall()
			}
			if _, e = holder.Exec(ctx, `SELECT pg_advisory_unlock($1)`, barrier); e != nil {
				t.Fatal(e)
			}
			ar, cr := <-appended, <-closed
			if ar.err != nil || cr.err != nil {
				t.Fatal(ar.err, cr.err)
			}
			if order == "append_first" {
				if cr.next.Closed || cr.next.Input.Event.ID != "two" || ar.receipt.Generation != 1 {
					t.Fatal(ar, cr)
				}
			} else {
				if !cr.next.Closed || ar.receipt.Generation != 2 {
					t.Fatal(ar, cr)
				}
			}
			g, e := s.Agent(ctx, k, "a")
			if e != nil || g.NextSequence != 2 || g.Cursor != 1 || g.ActiveGeneration != ar.receipt.Generation {
				t.Fatal(g, e)
			}
		})
	}
}
