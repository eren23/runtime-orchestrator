package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"testing"
	"time"
)

func waitSQL(t *testing.T, ctx context.Context, s *Store, query string, args ...any) {
	t.Helper()
	for {
		var yes bool
		if e := s.pool.QueryRow(ctx, query, args...).Scan(&yes); e != nil {
			t.Fatal(e)
		}
		if yes {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// SQL triggers hold the actual production transaction after it owns authority.
// Removing the authority lock/check allows the second side to cross the barrier.
func TestPolicyDispatchBothTransactionOrders(t *testing.T) {
	for _, kind := range []string{"action", "effect"} {
		for _, order := range []string{"restriction_first", "dispatch_first"} {
			t.Run(kind+"/"+order, func(t *testing.T) {
				s, k := policyFixture(t)
				ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				defer cancel()
				var dispatch func() error
				if kind == "action" {
					registerScript(t, s, k, "a", program.Script{Version: "scripted/v1", CopyEvent: true, Actions: []program.Instruction{{Kind: "message", Recipient: "b", FromEvent: true}}})
					registerScript(t, s, k, "b", program.Script{Version: "scripted/v1", CopyEvent: true})
					if _, e := s.AppendEvent(ctx, k, "a", execution.Submission{Version: 1, EventID: "e", ExpectedRevision: 1, Kind: "input", Data: json.RawMessage(`{}`)}); e != nil {
						t.Fatal(e)
					}
					decide(t, s, activationFor(k, "a", 1))
					dispatch = func() error { _, e := s.DispatchAction(ctx, activationFor(k, "a", 1)); return e }
				} else {
					if _, e := s.Reserve(ctx, k, core.EffectRequest{OperationID: "effect", ExpectedRevision: 1, Maximum: core.Budget{Tokens: 2}}); e != nil {
						t.Fatal(e)
					}
					dispatch = func() error { return s.Dispatch(ctx, k, "effect", 1) }
				}
				command := policyCommand("restrict", 1, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","recipients":[]}}`)
				if kind == "effect" {
					command = policyCommand("restrict", 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)
				}
				restrict := func() error { _, e := s.Accept(ctx, k, command); return e }
				barrier := time.Now().UnixNano()%1000000000 + 1
				holder, e := s.pool.Acquire(ctx)
				if e != nil {
					t.Fatal(e)
				}
				defer holder.Release()
				if _, e = holder.Exec(ctx, `SELECT pg_advisory_lock($1)`, barrier); e != nil {
					t.Fatal(e)
				}
				defer holder.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, barrier)
				table, condition := "experiments", "NEW.revision > OLD.revision"
				if order == "dispatch_first" {
					table = "proposed_actions"
					condition = "NEW.state = 'delivered'"
					if kind == "effect" {
						table = "effects"
						condition = "NEW.state = 'dispatched'"
					}
				}
				if _, e = s.pool.Exec(ctx, fmt.Sprintf(`CREATE FUNCTION policy_barrier() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN IF %s THEN PERFORM pg_advisory_xact_lock(%d); END IF; RETURN NEW; END $$; CREATE TRIGGER policy_barrier BEFORE UPDATE ON %s FOR EACH ROW EXECUTE FUNCTION policy_barrier()`, condition, barrier, table)); e != nil {
					t.Fatal(e)
				}
				first, second := dispatch, restrict
				if order == "restriction_first" {
					first, second = restrict, dispatch
				}
				one, two := make(chan error, 1), make(chan error, 1)
				go func() { one <- first() }()
				waitSQL(t, ctx, s, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND NOT granted AND objid=$1)`, barrier)
				var pid int
				if e = s.pool.QueryRow(ctx, `SELECT pid FROM pg_locks WHERE locktype='advisory' AND NOT granted AND objid=$1`, barrier).Scan(&pid); e != nil {
					t.Fatal(e)
				}
				go func() { two <- second() }()
				waitSQL(t, ctx, s, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid)))`, pid)
				if _, e = holder.Exec(ctx, `SELECT pg_advisory_unlock($1)`, barrier); e != nil {
					t.Fatal(e)
				}
				e1, e2 := <-one, <-two
				if e1 != nil {
					t.Fatal(e1)
				}
				if kind == "effect" && order == "restriction_first" {
					if !errors.Is(e2, core.ErrDenied) {
						t.Fatal(e2)
					}
				} else if e2 != nil {
					t.Fatal(e2)
				}
				var state string
				if kind == "effect" {
					if e = s.pool.QueryRow(ctx, `SELECT state FROM effects`).Scan(&state); e != nil {
						t.Fatal(e)
					}
					want := "reserved"
					if order == "dispatch_first" {
						want = "dispatched"
					}
					if state != want {
						t.Fatal(state, want)
					}
				} else {
					var inputs int
					if e = s.pool.QueryRow(ctx, `SELECT state,(SELECT count(*) FROM agent_inbox WHERE agent='b') FROM proposed_actions`).Scan(&state, &inputs); e != nil {
						t.Fatal(e)
					}
					want, n := "fenced", 0
					if order == "dispatch_first" {
						want, n = "delivered", 1
					}
					if state != want || inputs != n {
						t.Fatal(state, inputs)
					}
				}
				t.Log("observed SQL advisory barrier and blocked competing backend", order, kind, state)
			})
		}
	}
}
func TestPolicyConcurrentRevisionAndCancelIrreversible(t *testing.T) {
	s, k := policyFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, op := range []string{"one", "two"} {
		go func(op string) {
			<-start
			_, e := s.Accept(ctx, k, policyCommand(op, 1, `{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`))
			results <- e
		}(op)
	}
	close(start)
	success, conflicts := 0, 0
	for i := 0; i < 2; i++ {
		e := <-results
		if e == nil {
			success++
		} else if errors.Is(e, core.ErrConflict) {
			conflicts++
		} else {
			t.Fatal(e)
		}
	}
	if success != 1 || conflicts != 1 {
		t.Fatal(success, conflicts)
	}
	var rev, n, outbox int
	if e := s.pool.QueryRow(ctx, `SELECT revision,(SELECT count(*) FROM commands),(SELECT count(*) FROM outbox) FROM experiments`).Scan(&rev, &n, &outbox); e != nil || rev != 2 || n != 1 || outbox != 1 {
		t.Fatal(rev, n, outbox, e)
	}
	if _, e := s.Accept(ctx, k, core.Command{OperationID: "cancel", IdempotencyKey: "cancel", Kind: core.CommandCancel, ExpectedRevision: 2}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Accept(ctx, k, policyCommand("undo", 3, `{"schema_version":1,"type":"policy.patch","pause_new_admission":false}`)); !errors.Is(e, core.ErrDenied) {
		t.Fatal(e)
	}
	x, e := s.Get(ctx, k)
	if e != nil || !x.Fenced || x.Revision != 3 {
		t.Fatal(x, e)
	}
}
