package kubernetes_test

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	kube "github.com/eren23/runtime-orchestrator/internal/runtime/kubernetes"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// This tests emitted guard structure and actual adapter JSON transitions. It
// deliberately does not emulate/evaluate CEL or claim API-server enforcement.
func TestScheduledPodAdmissionShapesAndGuardContract(t *testing.T) {
	// The file has the role configurations and the admission policy of an earlier HA renderer.
	// This repository does not have that renderer, so the file is a fixed input.
	raw, err := os.ReadFile("../../../testdata/ha-render.json")
	if err != nil {
		t.Fatal(err)
	}
	var data struct {
		Roles map[string]struct {
			Pools []struct{ Pool runtimewire.Pool }
		}
		Policy struct {
			Spec struct{ Validations []struct{ Expression string } }
		}
	}
	if err = json.Unmarshal(raw, &data); err != nil {
		t.Fatal(err)
	}
	p := placement()
	p.Pool = data.Roles["api"].Pools[0].Pool
	f := runtimetest.NewKubernetes(t, noLaunch{}, func(c *kube.Config) {
		c.PodPolicyVersion = 1
		c.Namespace = "runtime-work"
		c.Argv = []string{"/usr/local/bin/python3", "-I", "-B", "/app/entry.py", "solver"}
	})
	p.Pool.ProviderBinding = f.Provider.ConfigurationDigest()
	clone := func(value map[string]any) map[string]any {
		b, _ := json.Marshal(value)
		var out map[string]any
		json.Unmarshal(b, &out)
		return out
	}
	var before map[string]any
	f.BeforeAdd = func() error { before = clone(f.Objects["pods/rt-"+p.Binding.Attempt[:48]]); return nil }
	var saved runtimewire.Object
	observed, err := f.Provider.Progress(context.Background(), p, saved, func(o runtimewire.Object) error { saved = o; return nil })
	if err != nil || observed.Pending {
		t.Fatalf("actual finalizer path: %v %#v", err, observed)
	}
	f.Mu.Lock()
	after := clone(f.Objects["pods/rt-"+p.Binding.Attempt[:48]])
	patches := f.AddPatches
	f.Mu.Unlock()
	if patches != 1 || before["spec"].(map[string]any)["nodeName"] != "fixture-node" || !reflect.DeepEqual(before["spec"], after["spec"]) {
		t.Fatal("actual finalizer patch changed scheduled spec")
	}
	if reflect.DeepEqual(before["metadata"], after["metadata"]) {
		t.Fatal("no metadata transition witnessed")
	}
	creation := clone(before)
	delete(creation["spec"].(map[string]any), "nodeName")
	reassigned := clone(after)
	reassigned["spec"].(map[string]any)["nodeName"] = "other-node"
	removed := clone(after)
	delete(removed["spec"].(map[string]any), "nodeName")
	successor := clone(after)
	successor["metadata"].(map[string]any)["uid"] = "successor"
	cases := []map[string]any{{"operation": "CREATE", "object": creation, "oldObject": nil, "expected_admission": true}, {"operation": "CREATE", "object": before, "oldObject": nil, "expected_admission": false}, {"operation": "UPDATE", "object": after, "oldObject": before, "expected_admission": true}, {"operation": "UPDATE", "object": reassigned, "oldObject": before, "expected_admission": false}, {"operation": "UPDATE", "object": removed, "oldObject": before, "expected_admission": false}, {"operation": "UPDATE", "object": successor, "oldObject": before, "expected_admission": false}}
	if path := os.Getenv("TASK10_ADMISSION_EVIDENCE"); path != "" {
		b, _ := json.MarshalIndent(map[string]any{"evaluation": "not CEL-evaluated; retained for pinned API-server qualification", "policy": data.Policy, "actual_adapter_cases": cases}, "", "  ")
		if err = os.WriteFile(path, b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	guard := ""
	lifetime := int64(0)
	for _, v := range data.Policy.Spec.Validations {
		if strings.Contains(v.Expression, "request.operation") {
			guard = v.Expression
		} else if strings.Contains(v.Expression, "!has(object.spec.nodeName)") {
			t.Fatal("unconditional nodeName predicate still rejects scheduled UPDATE")
		}
		if m := regexp.MustCompile(`activeDeadlineSeconds <= ([0-9]+)`).FindStringSubmatch(v.Expression); len(m) == 2 {
			lifetime, _ = strconv.ParseInt(m[1], 10, 64)
		}
	}
	if lifetime != p.Pool.ExposureSeconds() || int64(before["spec"].(map[string]any)["activeDeadlineSeconds"].(float64)) != lifetime {
		t.Fatal("actual adapter lifetime and emitted admission limit differ")
	}
	for _, required := range []string{"request.operation == 'CREATE'", "request.operation == 'UPDATE'", "!has(object.spec.nodeName)", "oldObject.spec.nodeName == object.spec.nodeName", "oldObject.metadata.uid == object.metadata.uid", "oldObject.metadata.name == object.metadata.name", "oldObject.metadata.namespace == object.metadata.namespace"} {
		if !strings.Contains(guard, required) {
			t.Fatalf("emitted policy lacks scheduled-update contract %q; CEL not evaluated", required)
		}
	}
}
