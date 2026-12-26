package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// An unverified observation cannot complete a real PostgreSQL operation. The
// removed provider's SDK/wire parser is not exercised here: these explicit
// faults retain the ownership, financial holds and no-publication witnesses.
func TestModelUnverifiedEvidencePreservesOwnershipAndHolds(t *testing.T) {
	for _, operation := range []string{"count", "create", "lookup", "cancel"} {
		t.Run(operation, func(t *testing.T) {
			s, _ := database(t)
			q := modelRequest(t, s)
			witness := &modelWitness{}
			switch operation {
			case "count":
				witness.countUnavailable = true
			case "create":
				witness.fail = "lost"
			default:
				witness.unverified = true
			}
			a := modelAdapter(t, s, witness)
			ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			first, e := a.InvokeProgress(ctx, q)
			if e != nil {
				t.Fatal(e)
			}
			switch operation {
			case "count":
				if first.Progress.State != runtimewire.Completed || first.Result.Usage != (core.Budget{}) {
					t.Fatal("unverified count submitted generation or invented usage", first)
				}
				if e = s.Settle(ctx, q.Scope, q.Key, core.Succeeded, first.Result.Usage); e != nil {
					t.Fatal(e)
				}
			case "create":
				if first.Progress.State != runtimewire.Unknown {
					t.Fatal("uncertain dispatch became completion proof", first)
				}
			case "lookup":
				p, e := a.LookupProgress(ctx, q)
				if e != nil || p.Progress.State == runtimewire.Completed || len(p.Result.Response) != 0 {
					t.Fatal("unverified original-ID evidence accepted", p, e)
				}
			case "cancel":
				if _, e = a.ReconcileAccounting(ctx, q, true); !errors.Is(e, runtimewire.ErrUnknown) {
					t.Fatal("unverified accounting evidence accepted", e)
				}
			}
			// An original invocation replay may only observe the existing claim.
			if _, e = a.InvokeProgress(ctx, q); e != nil {
				t.Fatal(e)
			}
			var state, id string
			var input, output, money int64
			var published int
			if e = s.pool.QueryRow(ctx, `SELECT state,provider_id FROM model_operations`).Scan(&state, &id); e != nil {
				t.Fatal(e)
			}
			if e = s.pool.QueryRow(ctx, `SELECT held_input,held_output,held_micros FROM model_run_usage`).Scan(&input, &output, &money); e != nil {
				t.Fatal(e)
			}
			if e = s.pool.QueryRow(ctx, `SELECT count(*) FROM agent_inbox WHERE agent='b'`).Scan(&published); e != nil {
				t.Fatal(e)
			}
			x, e := s.Get(ctx, q.Scope)
			if e != nil {
				t.Fatal(e)
			}
			expectedCalls := 3
			if operation == "count" {
				expectedCalls = 1
				if state != "terminal" || id != "" || input != 0 || output != 0 || money != 10 || x.Reserved.Micros != 10 {
					t.Fatal(state, id, input, output, money, x)
				}
			} else {
				if operation == "create" {
					expectedCalls = 2
					if id != "" {
						t.Fatal("unverified create identity persisted", id)
					}
				} else if id != "resp_original" {
					t.Fatal("original provider identity lost", id)
				}
				if state != "dispatched" || input != 100 || output != 2048 || money != 20990 || x.Reserved.Micros != 100000 {
					t.Fatal(state, input, output, money, x)
				}
			}
			if published != 0 || x.Used != (core.Budget{}) || len(witness.operations) != expectedCalls {
				t.Fatal("publication, settlement, or repeated dispatch", published, x, witness.operations)
			}
			creates := 0
			for _, call := range witness.operations {
				if call == "create" {
					creates++
				}
			}
			if creates > 1 {
				t.Fatal("duplicate paid dispatch", witness.operations)
			}
		})
	}
}
