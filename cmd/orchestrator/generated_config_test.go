package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestGeneratedPoolsMatchRealProgressContract(t *testing.T) {
	// The file has the role configurations and the admission policy of an earlier HA renderer.
	// This repository does not have that renderer, so the file is a fixed input.
	output, err := os.ReadFile("../../testdata/ha-render.json")
	if err != nil {
		t.Fatal(err)
	}
	var result struct {
		Roles  map[string]json.RawMessage
		Policy json.RawMessage
	}
	if err = json.Unmarshal(output, &result); err != nil {
		t.Fatal(err)
	}
	expectedPools := map[string]int64{"solver": 15, "tool": 2, "candidate": 2, "finalizer": 15, "probe": 15, "perturber": 15, "scorer": 15, "mission-scorer-v1": 15, "mission-load-v1": 15}
	if len(result.Roles) != 3 {
		t.Fatalf("expected exact api/execution/maintenance configs, got %d", len(result.Roles))
	}
	count := 0
	for role, raw := range result.Roles {
		if role != "api" && role != "execution" && role != "maintenance" {
			t.Fatalf("unlisted native config role %s", role)
		}
		seen := map[string]bool{}
		path := filepath.Join(t.TempDir(), "runtime.json")
		if err = os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
		config, err := loadRuntime(path)
		if err != nil {
			t.Fatalf("real %s config loader: %v", role, err)
		}
		if config.CatalogOnly != (role == "api") {
			t.Fatal("catalog role drift")
		}
		for _, entry := range config.Pools {
			count++
			name := strings.TrimPrefix(entry.Pool.ID, "ha-")
			seconds, listed := expectedPools[name]
			if !listed || seen[name] || entry.Pool.ID != "ha-"+name || entry.Pool.Seconds != seconds {
				t.Fatalf("exact native role/deadline drift %s/%s: %d", role, entry.Pool.ID, entry.Pool.Seconds)
			}
			seen[name] = true
			if entry.Pool.CPU != 100 || entry.Pool.Memory != 67108864 || entry.Pool.Image != "local/"+name+"@sha256:"+strings.Repeat("a", 64) {
				t.Fatalf("native resource/image binding drift %s/%s", role, name)
			}
			if !reflect.DeepEqual(entry.Kubernetes.Argv, []string{"/usr/local/bin/python3", "-I", "-B", "/app/entry.py", name}) {
				t.Fatalf("fixed entrypoint drift %s/%s", role, name)
			}
			if !entry.Pool.ProfileValid() {
				t.Fatalf("generated %s/%s invalid progress timing: provisioning=%d execution=%d", role, entry.Pool.ID, entry.Pool.ProvisionSeconds, entry.Pool.Seconds)
			}
			if entry.Pool.ExposureSeconds() > 120 {
				t.Fatal("actual exposure exceeds admission lifetime")
			}
			if role == "api" && (entry.Kubernetes.Token != "" || entry.Kubernetes.TokenFile != "" || len(entry.Kubernetes.RunnerCAKey) != 0) {
				t.Fatal("catalog has dispatch credential")
			}
		}
		if len(seen) != len(expectedPools) {
			t.Fatalf("missing exact native pools for %s", role)
		}
	}
	if count != 27 {
		t.Fatalf("unexpected generated pools %d", count)
	}
	if !strings.Contains(string(result.Policy), "activeDeadlineSeconds") {
		t.Fatal("actual policy missing lifetime bound")
	}
}
