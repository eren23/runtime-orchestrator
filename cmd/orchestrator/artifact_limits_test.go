package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
)

func artifactFile(t *testing.T, limits map[string]int64) string {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal([]byte(planeCatalog), &doc); err != nil {
		t.Fatal(err)
	}
	if limits != nil {
		doc["ArtifactLimits"] = limits
	}
	data, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "runtime.json")
	if err = os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func objectPlan(run, tenant, all int64) map[string]int64 {
	return map[string]int64{"RunObjects": run, "TenantObjects": tenant, "Objects": all, "RunBytes": 1 << 26, "TenantBytes": 1 << 30, "Bytes": 1 << 40, "Pending": 64}
}

func TestArtifactPolicyValidation(t *testing.T) {
	reject := func(limits map[string]int64) {
		t.Helper()
		if _, err := loadRuntime(artifactFile(t, limits)); !errors.Is(err, core.ErrInvalid) {
			t.Fatalf("Accepted invalid limits %v. Got %v.", limits, err)
		}
	}
	reject(map[string]int64{})
	reject(map[string]int64{"RunObjects": 4222})
	for key, value := range map[string]int64{"Extra": 1, "Objects": 1000001, "RunObjects": 0, "TenantObjects": 100, "RunBytes": -1, "TenantBytes": 1, "Bytes": 1<<40 + 1, "Pending": 65} {
		limits := objectPlan(4222, 10000, 1000000)
		limits[key] = value
		reject(limits)
	}
}

func TestArtifactPolicyMigration(t *testing.T) {
	ctx, s, w, authority := podDatabase(t)
	if _, err := w.Exec(ctx, "ALTER TABLE artifact_quota_lock DROP COLUMN limits"); err != nil {
		t.Fatal(err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := configureRecovery(ctx, s, authority); err != nil {
		t.Fatal(err)
	}
	if err := configureRuntime(ctx, s, config{}); err != nil {
		t.Fatal(err)
	}
	path := artifactFile(t, objectPlan(1000, 10000, 1000000))
	if err := configureRuntime(ctx, s, config{runtimeConfig: path, role: "serve"}); err != nil {
		t.Fatal("The file and the defaults differ.", err)
	}
	if err := s.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	path = artifactFile(t, objectPlan(5000, 10000, 1000000))
	if err := configureRuntime(ctx, s, config{runtimeConfig: path, role: "serve"}); !errors.Is(err, core.ErrConflict) {
		t.Fatal("Migration must keep the original limits.", err)
	}
}

// Exercise real uploads at the last free slot. Read the stored counts on another connection.
func TestArtifactPolicyAcrossRuns(t *testing.T) {
	ctx, s, w, authority := podDatabase(t)
	if err := configureRecovery(ctx, s, authority); err != nil {
		t.Fatal(err)
	}
	path := artifactFile(t, objectPlan(4222, 7389, 7390))
	run := func(path string) error { return configureRuntime(ctx, s, config{runtimeConfig: path, role: "serve"}) }
	if err := run(path); err != nil {
		t.Fatal(err)
	}
	if err := run(path); err != nil {
		t.Fatal("The same limits must survive restart.", err)
	}
	for _, other := range []string{artifactFile(t, objectPlan(4223, 7389, 7390)), artifactFile(t, nil)} {
		if err := run(other); !errors.Is(err, core.ErrConflict) {
			t.Fatalf("Expected a replica conflict. Got %v.", err)
		}
	}
	create := func(org, id string, seed int) core.Scope {
		t.Helper()
		k := core.Scope{OrganizationID: org, ExperimentID: id}
		if _, err := s.Create(ctx, k, core.Budget{}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Exec(ctx, `INSERT INTO local_artifact_owners(org,run,agent,action,size) SELECT $1,$2,'test','item-'||i,100 FROM generate_series(1,$3::int) i`, org, id, seed); err != nil {
			t.Fatal(err)
		}
		return k
	}
	upload := func(k core.Scope, n int, want error) {
		t.Helper()
		key := fmt.Sprintf("op-%d", n)
		data := []byte("x")
		request := execution.InputIngest{Version: 1, OperationID: key, IdempotencyKey: key, ExpectedRevision: 1, MediaType: "text/plain", Size: 1, Content: data, SHA256: program.Digest(data)}
		if _, err := s.IngestInput(ctx, k, "actor", request); !errors.Is(err, want) {
			t.Fatalf("Upload %v %d. Got %v. Expected %v.", k, n, err, want)
		}
	}
	a := create("first", "c0", 4221)
	upload(a, 1, nil)
	upload(a, 2, core.ErrExhausted)
	b := create("first", "c5", 3166)
	upload(b, 1, nil)
	upload(b, 2, core.ErrExhausted)
	c := create("second", "other", 0)
	upload(c, 1, nil)
	upload(c, 2, core.ErrExhausted)
	upload(a, 1, nil)
	var count int
	if err := w.QueryRow(ctx, "SELECT count(*) FROM input_ingests").Scan(&count); err != nil || count != 3 {
		t.Fatalf("Unexpected retained inputs %d. %v", count, err)
	}
}
