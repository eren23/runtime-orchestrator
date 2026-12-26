package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/capacity"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/postgres"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"github.com/jackc/pgx/v5"
)

// Isolated real PostgreSQL with a 30s deadline and independent SQL connection.
// Fixtures own schema/store cleanup. No production credentials are loaded.
func podDatabase(t *testing.T) (context.Context, *postgres.Store, *pgx.Conn, string) {
	t.Helper()
	dsn := os.Getenv("ORCHESTRATOR_TEST_POSTGRES_URL")
	if dsn == "" {
		t.Skip("ORCHESTRATOR_TEST_POSTGRES_URL absent: real PostgreSQL not verified")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	admin, e := pgx.Connect(ctx, dsn)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = admin.Close(c)
	})
	schema := fmt.Sprintf("pod_limit_%d", time.Now().UnixNano())
	if _, e = admin.Exec(ctx, "CREATE SCHEMA "+pgx.Identifier{schema}.Sanitize()); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, e := admin.Exec(c, "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); e != nil {
			t.Error(e)
		}
	})
	u, e := url.Parse(dsn)
	if e != nil {
		t.Fatal(e)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	s, e := postgres.Open(ctx, u.String())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(s.Close)
	if e = s.Migrate(ctx); e != nil {
		t.Fatal(e)
	}
	w, e := pgx.Connect(ctx, u.String())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = w.Close(c)
	})
	v := recovery.Install{Activation: recovery.Activation{Deployment: "pod-fixture", Epoch: 1}, ExpectedEpoch: 1, Mode: "new", Actor: "fixture", Reason: "new isolated schema"}
	if e = s.InstallRecovery(ctx, v); e != nil {
		t.Fatal(e)
	}
	raw, e := json.Marshal(v)
	if e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "recovery.json")
	if e = os.WriteFile(path, raw, 0600); e != nil {
		t.Fatal(e)
	}
	return ctx, s, w, path
}

func TestOldDatabaseIsRefused(t *testing.T) {
	ctx, s, w, path := podDatabase(t)
	if e := configureRecovery(ctx, s, path); e != nil {
		t.Fatal("fresh schema refused", e)
	}
	// On the baseline this table is only fixture data. Thus the test compiles
	// and reaches the missing startup refusal, rather than failing on missing DDL.
	if _, e := w.Exec(ctx, `CREATE TABLE IF NOT EXISTS slim_schema(singleton boolean PRIMARY KEY CHECK(singleton)); DELETE FROM slim_schema`); e != nil {
		t.Fatal(e)
	}
	if e := s.Migrate(ctx); e != nil {
		t.Fatal(e)
	} // migration must not re-attest an old schema
	if e := configureRecovery(ctx, s, path); !errors.Is(e, core.ErrDenied) {
		t.Fatal("old database accepted", e)
	}
	var rows int
	if e := w.QueryRow(ctx, `SELECT count(*) FROM slim_schema`).Scan(&rows); e != nil || rows != 0 {
		t.Fatal("marker reissued", rows, e)
	}
}

// planeCatalog is the catalog form emitted by plane.sh, with the pool t4a-p1 on progress version 1.
// Private provider material is omitted by that producer for this role.
var planeCatalog = `{"Version":1,"CatalogOnly":true,"Mode":"disposable-smoke","Gateways":[],"Pools":[{"Organizations":["org","other"],"Pool":{"pool_id":"t4a-p1","pool_revision":"r1","profile_revision":"amd64-gvisor-none-v1","image":"example/app@sha256:` + strings.Repeat("a", 64) + `","provider_binding":"` + strings.Repeat("0", 64) + `","admission":"disposable-smoke","settlement_mode":"reserved_maximum_estimate","qualification":"contract-tested-unqualified","financial_mode":"estimated","cpu_millis":100,"memory_bytes":67108864,"output_bytes":131072,"progress_version":1,"provisioning_seconds":60,"deadline_seconds":15,"maximum_exposure":{"Tokens":0,"Micros":10}},"Kubernetes":{"Endpoint":"https://kubernetes.default.svc","Namespace":"workloads","RuntimeClass":"gvisor","Architecture":"amd64","Isolation":"gvisor","Recovery":"none","Argv":["/usr/local/bin/python3","-I","-B","/app/smoke_program.py"]}}]}`

// Intent: runtime pools serve only OCI steps, and an OCI step runs only on progress version 1. The catalog
// role refuses a pool on progress version 0 when it loads the runtime configuration, with a clear error.
func TestCatalogRuntimeRefusesProgressZeroPool(t *testing.T) {
	ctx, s, _, _ := podDatabase(t)
	var doc map[string]any
	if e := json.Unmarshal([]byte(planeCatalog), &doc); e != nil {
		t.Fatal(e)
	}
	pool := doc["Pools"].([]any)[0].(map[string]any)["Pool"].(map[string]any)
	delete(pool, "progress_version")
	delete(pool, "provisioning_seconds")
	pool["deadline_seconds"] = 30
	data, e := json.Marshal(doc)
	if e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "runtime.json")
	if e = os.WriteFile(path, data, 0600); e != nil {
		t.Fatal(e)
	}
	e = configureRuntime(ctx, s, config{runtimeConfig: path, role: "serve"})
	if !errors.Is(e, core.ErrInvalid) || !strings.Contains(fmt.Sprint(e), "progress_version 1") {
		t.Fatal("catalog pool on progress version 0 accepted", e)
	}
	if shown := runtimeRejected("runtime configuration rejected", e); !strings.Contains(shown.Error(), "progress_version 1") {
		t.Fatal("role startup hides the refusal of the catalog pool:", shown)
	}
}

// Intent: the API role loads the catalog of a plane that has a pool with start "pool".
// Preconditions: the catalog of plane.sh, with "start": "pool" and "pool_size": 3 on its pool.
// Action: configureRuntime of the catalog role ("serve").
// Witness: the error of configureRuntime.
// Invariant: a catalog reader cannot dispatch, so its provider refuses each call. The store accepts start "pool" only
// with a staged provider, so the catalog provider of that pool must be staged.
// Verdict: the catalog loads.
func TestCatalogRuntimeLoadsPoolStart(t *testing.T) {
	ctx, s, _, _ := podDatabase(t)
	var doc map[string]any
	if e := json.Unmarshal([]byte(planeCatalog), &doc); e != nil {
		t.Fatal(e)
	}
	pool := doc["Pools"].([]any)[0].(map[string]any)["Pool"].(map[string]any)
	pool["start"], pool["pool_size"] = "pool", 3
	data, e := json.Marshal(doc)
	if e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "runtime.json")
	if e = os.WriteFile(path, data, 0600); e != nil {
		t.Fatal(e)
	}
	if e = configureRuntime(ctx, s, config{runtimeConfig: path, role: "serve"}); e != nil {
		t.Fatal("the API role refuses a pool with start \"pool\":", e)
	}
}

// Intent: the API role loads a pool with start "warm", as it loads one with start "pool". Verdict: no refusal.
func TestCatalogRuntimeLoadsWarmStart(t *testing.T) {
	ctx, s, _, _ := podDatabase(t)
	var doc map[string]any
	if e := json.Unmarshal([]byte(planeCatalog), &doc); e != nil {
		t.Fatal(e)
	}
	pool := doc["Pools"].([]any)[0].(map[string]any)["Pool"].(map[string]any)
	pool["start"], pool["pool_size"], pool["step_version"] = "warm", 2, 2
	data, e := json.Marshal(doc)
	if e != nil {
		t.Fatal(e)
	}
	path := filepath.Join(t.TempDir(), "runtime.json")
	if e = os.WriteFile(path, data, 0600); e != nil {
		t.Fatal(e)
	}
	if e = configureRuntime(ctx, s, config{runtimeConfig: path, role: "serve"}); e != nil {
		t.Fatal("the API role refuses a pool with start \"warm\":", e)
	}
}

func TestRoleStartupNamesTheProgressVersionField(t *testing.T) {
	const msg = "runtime configuration rejected"
	// The pool ID comes from the file before any check of it, so it stays out of the log.
	refused := runtimeRejected(msg, fmt.Errorf("runtime pool %q: %w", "unchecked-pool-id", postgres.ErrProgressZeroPool))
	if !strings.HasPrefix(refused.Error(), msg) || !strings.Contains(refused.Error(), "progress_version 1") || strings.Contains(refused.Error(), "unchecked-pool-id") || !errors.Is(refused, core.ErrInvalid) {
		t.Fatal("role startup message does not give only the fixed refusal text:", refused)
	}
	if other := runtimeRejected(msg, errors.New("token file /secret unreadable")); other.Error() != msg {
		t.Fatal("role startup forwards configuration detail:", other)
	}
}

func TestPlaneRuntimeConfigStillLoads(t *testing.T) {
	for _, explicit := range []bool{true, false} {
		t.Run(map[bool]string{true: "mission-six", false: "default-four"}[explicit], func(t *testing.T) {
			ctx, s, w, _ := podDatabase(t)
			// The catalog of plane.sh, with the physical block of a mission file.
			raw := planeCatalog
			var doc map[string]any
			if e := json.Unmarshal([]byte(raw), &doc); e != nil {
				t.Fatal(e)
			}
			if explicit {
				doc["PhysicalLimits"] = capacity.PhysicalLimits{GlobalActive: 6, PoolActive: 6, TenantActive: 6, RunActive: 6, GlobalPending: 32, PoolPending: 32, TenantPending: 32, RunPending: 32}
			}
			data, e := json.Marshal(doc)
			if e != nil {
				t.Fatal(e)
			}
			path := filepath.Join(t.TempDir(), "runtime.json")
			if e = os.WriteFile(path, data, 0600); e != nil {
				t.Fatal(e)
			}
			if _, e = loadRuntime(path); e != nil {
				t.Fatal("plane document refused", e)
			}
			if e = configureRuntime(ctx, s, config{runtimeConfig: path, role: "serve"}); e != nil {
				t.Fatal("plane setup", e)
			}
			var stored []byte
			if e = w.QueryRow(ctx, `SELECT configuration FROM physical_configuration WHERE singleton`).Scan(&stored); e != nil {
				t.Fatal(e)
			}
			var limits capacity.PhysicalLimits
			if e = json.Unmarshal(stored, &limits); e != nil {
				t.Fatal(e)
			}
			want := 4
			if explicit {
				want = 6
			}
			if limits.GlobalActive != want {
				t.Fatal("plane limit", limits.GlobalActive, want)
			}
		})
	}
}
