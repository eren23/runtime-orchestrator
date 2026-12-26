package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"github.com/jackc/pgx/v5"
)

// A sealed runtime fixture for the retained delayed cleanup reply test.
func sealedPhysicalFixture(t *testing.T) (*Store, *pgx.Conn, core.Scope) {
	t.Helper()
	s, dsn := database(t)
	ctx := context.Background()
	cfg := testRuntimeConfig(&runtimeProvider{})
	if e := s.ConfigureRuntime(ctx, []runtimewire.PoolConfig{cfg}, []byte("01234567890123456789012345678901"), true); e != nil {
		t.Fatal(e)
	}
	k := core.Scope{OrganizationID: "org", ExperimentID: "sealed"}
	in := physicalInput(t, s, k, "a", cfg)
	if _, e := s.admitRuntime(ctx, in, cfg); e != nil {
		t.Fatal(e)
	}
	w, e := pgx.Connect(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { w.Close(context.Background()) })
	for _, q := range []string{
		`UPDATE agent_activations SET state='closed'`,
		`UPDATE agent_states SET active_generation=NULL,status='idle'`,
		`UPDATE experiments SET retention_phase='closed',fenced=true`,
		`INSERT INTO run_retention(org,run,close_operation,closed_at,expires_at) VALUES('org','sealed','legacy-close',clock_timestamp()-interval '31 days',clock_timestamp()-interval '1 day')`,
		`INSERT INTO retention_manifest(org,run,table_index,row_key,digest) VALUES('org','sealed',8,ARRAY['a','legacy'], 'immutable-legacy-digest')`,
	} {
		if _, e := w.Exec(ctx, q); e != nil {
			t.Fatal(e)
		}
	}
	return s, w, k
}

func physicalEvidence(t *testing.T, w *pgx.Conn) string {
	t.Helper()
	var raw string
	e := w.QueryRow(context.Background(), `SELECT jsonb_build_array((SELECT jsonb_agg(to_jsonb(r) ORDER BY agent,decision) FROM runtime_attempts r),(SELECT jsonb_agg(to_jsonb(e) ORDER BY operation) FROM effects e),(SELECT jsonb_agg(to_jsonb(m) ORDER BY table_index,row_key) FROM retention_manifest m))::text`).Scan(&raw)
	if e != nil {
		t.Fatal(e)
	}
	return raw
}

type cleanupLifecycleProvider struct {
	*runtimeProvider
	calls    int
	onDelete func()
}

func (p *cleanupLifecycleProvider) Inspect(ctx context.Context, in runtimewire.Placement) (runtimewire.Object, error) {
	p.calls++
	return p.runtimeProvider.Inspect(ctx, in)
}
func (p *cleanupLifecycleProvider) Delete(ctx context.Context, in runtimewire.Placement, o runtimewire.Object) (runtimewire.Object, error) {
	p.calls++
	if p.onDelete != nil {
		p.onDelete()
		return runtimewire.Object{}, runtimewire.ErrUnknown
	}
	return p.runtimeProvider.Delete(ctx, in, o)
}

func TestPhysicalCleanupDelayedReplyAfterClosure(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		t.Run(fmt.Sprint("confirmed_", confirmed), func(t *testing.T) {
			s, w, k := sealedPhysicalFixture(t)
			ctx := context.Background()
			if _, e := w.Exec(ctx, `UPDATE experiments SET retention_phase='open'`); e != nil {
				t.Fatal(e)
			}
			var raw []byte
			var decision string
			if e := w.QueryRow(ctx, `SELECT placement,decision FROM runtime_attempts`).Scan(&raw, &decision); e != nil {
				t.Fatal(e)
			}
			var placement runtimewire.Placement
			if e := json.Unmarshal(raw, &placement); e != nil {
				t.Fatal(e)
			}
			obj := runtimewire.Object{Binding: placement.Binding, InputDigest: placement.InputDigest}
			obj.Binding.UID = "known"
			obj.Binding.PhysicalUID = "pod"
			raw, _ = json.Marshal(obj)
			if _, e := w.Exec(ctx, `UPDATE runtime_attempts SET object=$1`, raw); e != nil {
				t.Fatal(e)
			}
			var sealed string
			p := &cleanupLifecycleProvider{runtimeProvider: &runtimeProvider{obj: obj}, onDelete: func() {
				// A peer completed cleanup and sealed the evidence before this lost reply.
				if confirmed {
					if _, e := w.Exec(ctx, `UPDATE runtime_attempts SET cleanup='confirmed'`); e != nil {
						t.Fatal(e)
					}
				}
				if _, e := w.Exec(ctx, `UPDATE experiments SET retention_phase='closed'`); e != nil {
					t.Fatal(e)
				}
				sealed = physicalEvidence(t, w)
			}}
			cfg := s.runtimePools["p"]
			cfg.Provider = p
			s.runtimePools["p"] = cfg
			if e := s.ReconcileRuntimeCleanup(ctx, k, "a", decision); e == nil {
				t.Fatal("lost reply unexpectedly successful")
			}
			if p.calls != 2 || physicalEvidence(t, w) != sealed {
				t.Fatal("late error rewrote sealed evidence", p.calls)
			}
		})
	}
}
