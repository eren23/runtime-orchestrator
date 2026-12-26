package kubernetes

import (
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
	"time"
)

func TestWholePodBoundaryRejectsInjectedAuthority(t *testing.T) {
	c := &Client{config: Config{RuntimeClass: "gvisor", Architecture: "amd64"}}
	p := runtimewire.Placement{Binding: runtimewire.Binding{Attempt: strings.Repeat("a", 64)}, Pool: runtimewire.Pool{Image: "local/runner@sha256:" + strings.Repeat("b", 64), CPU: 100, Memory: 64 << 20, ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15}, Deadline: time.Now().Add(time.Minute)}
	for _, fault := range []string{"positive", "extra-container", "ephemeral", "host", "group", "mount", "capability", "resource"} {
		t.Run(fault, func(t *testing.T) {
			spec := c.sandbox(p).Spec["podTemplate"].(map[string]any)["spec"].(map[string]any)
			container := spec["containers"].([]any)[0].(map[string]any)
			switch fault {
			case "extra-container":
				spec["containers"] = append(spec["containers"].([]any), container)
			case "ephemeral":
				spec["ephemeralContainers"] = []any{container}
			case "host":
				spec["hostPID"] = true
			case "group":
				spec["securityContext"] = map[string]any{"supplementalGroups": []any{0}}
			case "mount":
				container["volumeMounts"].([]any)[0].(map[string]any)["mountPropagation"] = "Bidirectional"
			case "capability":
				container["securityContext"].(map[string]any)["capabilities"] = map[string]any{"add": []any{"SYS_ADMIN"}}
			case "resource":
				container["resources"].(map[string]any)["limits"] = map[string]any{"cpu": "1", "nvidia.com/gpu": "1"}
			}
			if safePod(spec) != (fault == "positive") {
				t.Fatalf("boundary verdict for %s", fault)
			}
		})
	}
}

// A real API server omits hostNetwork, hostPID and hostIPC from a pod when they are false. The fakes return them.
// K3s v1.37.1 with Agent Sandbox v1.0.8 showed this on a cloud host (2026-11-12 and 2026-11-13).
func TestPodFromAPIServerWithoutFalseHostFieldsMatches(t *testing.T) {
	c := &Client{config: Config{RuntimeClass: "gvisor", Architecture: "amd64"}}
	p := runtimewire.Placement{Binding: runtimewire.Binding{Attempt: strings.Repeat("a", 64)}, Pool: runtimewire.Pool{Image: "local/runner@sha256:" + strings.Repeat("b", 64), CPU: 100, Memory: 64 << 20, Seconds: 30, ProgressVersion: 1}, Deadline: time.Now().Add(time.Minute)}
	served := func(change func(map[string]any)) Resource {
		raw, _ := json.Marshal(c.sandbox(p).Spec["podTemplate"].(map[string]any)["spec"])
		var spec map[string]any
		if e := json.Unmarshal(raw, &spec); e != nil {
			t.Fatal(e)
		}
		for _, k := range []string{"hostNetwork", "hostPID", "hostIPC"} {
			delete(spec, k)
		}
		change(spec)
		return Resource{Spec: spec}
	}
	if _, wait, e := c.pendingPod(p, Resource{}, progress{}, served(func(map[string]any) {})); e != nil || !wait {
		t.Fatalf("pod as the API server returns it: wait=%v error=%v", wait, e)
	}
	security := func(s map[string]any) map[string]any {
		return s["containers"].([]any)[0].(map[string]any)["securityContext"].(map[string]any)
	}
	// safePod accepts the last two changes. Only the comparison with the template rejects them.
	for name, change := range map[string]func(map[string]any){
		"host field true":              func(s map[string]any) { s["hostPID"] = true },
		"absent shareProcessNamespace": func(s map[string]any) { delete(s, "shareProcessNamespace") },
		"absent runAsNonRoot":          func(s map[string]any) { delete(security(s), "runAsNonRoot") },
	} {
		if _, _, e := c.pendingPod(p, Resource{}, progress{}, served(change)); !errors.Is(e, core.ErrConflict) {
			t.Fatalf("%s: error=%v", name, e)
		}
	}
	template := map[string]any{"hostPID": false}
	if !podSubset(template, map[string]any{}) || podSubset(template, map[string]any{"hostPID": true}) || podSubset(template, map[string]any{"hostPID": nil}) {
		t.Fatal("an absent host field reads as false, and each other value is a conflict")
	}
}

// memoryQuantity writes a value that is not a multiple of 1 Ki as a plain byte count. An API server returns the
// canonical form of that count (100000000 becomes 100M), and the comparison with the template reads a conflict.
// The product refuses each memory value that is not a multiple of 1 MiB before it sends a request.
func TestMemoryNotMultipleOfMiBIsRefused(t *testing.T) {
	c := &Client{config: Config{RuntimeClass: "gvisor", Architecture: "amd64"}}
	p := runtimewire.Placement{Binding: runtimewire.Binding{Attempt: strings.Repeat("a", 64)}, Pool: runtimewire.Pool{Image: "local/runner@sha256:" + strings.Repeat("b", 64), CPU: 100, Memory: 64 << 20, ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15}, InputDigest: strings.Repeat("d", 64), Credential: []byte(strings.Repeat("k", 32)), Deadline: time.Now().Add(time.Minute)}
	if !valid(p) {
		t.Fatal("control: a multiple of 1 MiB must be valid")
	}
	for _, memory := range []int64{100000000, 64<<20 + 1024} {
		p.Pool.Memory = memory
		if valid(p) {
			t.Errorf("memory %d is not a multiple of 1 MiB and is valid", memory)
		}
	}
	// The cause, which the refusal keeps away from a cluster.
	p.Pool.Memory = 100000000
	raw, _ := json.Marshal(c.sandbox(p).Spec["podTemplate"].(map[string]any)["spec"])
	var spec map[string]any
	if e := json.Unmarshal(raw, &spec); e != nil {
		t.Fatal(e)
	}
	if _, wait, e := c.pendingPod(p, Resource{}, progress{}, Resource{Spec: spec}); e != nil || !wait {
		t.Fatalf("control: the pod with the bytes of the template: wait=%v error=%v", wait, e)
	}
	resources := spec["containers"].([]any)[0].(map[string]any)["resources"].(map[string]any)
	for _, k := range []string{"requests", "limits"} {
		resources[k].(map[string]any)["memory"] = "100M"
	}
	if _, _, e := c.pendingPod(p, Resource{}, progress{}, Resource{Spec: spec}); !errors.Is(e, core.ErrConflict) {
		t.Fatalf("canonical memory quantity against the template: error=%v", e)
	}
}

// Intent: a pool can let its pods use idle CPU of the node. Precondition: a pool of 250 millis. Action: set a limit of 500.
// Witness: the pod template and the JSON of the pool. Verdict: only the CPU limits change, and a pool without the field keeps its bytes.
func TestCPULimitAboveTheRequest(t *testing.T) {
	c := &Client{config: Config{RuntimeClass: "gvisor", Architecture: "amd64"}}
	p := runtimewire.Placement{Binding: runtimewire.Binding{Attempt: strings.Repeat("a", 64)}, Pool: runtimewire.Pool{Image: "local/runner@sha256:" + strings.Repeat("b", 64), CPU: 250, Memory: 64 << 20, ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15}, InputDigest: strings.Repeat("d", 64), Credential: []byte(strings.Repeat("k", 32)), Deadline: time.Now().Add(time.Minute)}
	for limit, want := range map[int64]string{0: "250m", 250: "250m", 500: "500m", 4000: "4"} {
		p.Pool.CPULimit = limit
		if !valid(p) {
			t.Fatal("refused limit", limit)
		}
		spec := c.sandbox(p).Spec["podTemplate"].(map[string]any)["spec"].(map[string]any)
		for _, kind := range []string{"initContainers", "containers"} {
			r := spec[kind].([]any)[0].(map[string]any)["resources"].(map[string]any)
			requests, limits := r["requests"].(map[string]any), r["limits"].(map[string]any)
			if requests["cpu"] != "250m" || limits["cpu"] != want || requests["memory"] != "64Mi" || limits["memory"] != "64Mi" {
				t.Errorf("%s with limit %d: %v", kind, limit, r)
			}
		}
		if _, wait, e := c.pendingPod(p, Resource{}, progress{}, Resource{Spec: spec}); e != nil || !wait {
			t.Errorf("the provider refuses the pod of limit %d: wait=%v error=%v", limit, wait, e)
		}
	}
	for _, limit := range []int64{-1, 249, 4001} {
		if p.Pool.CPULimit = limit; valid(p) {
			t.Errorf("limit %d is valid", limit)
		}
	}
	for limit, name := range map[int64]string{0: "", 500: `"cpu_limit_millis":500`} {
		p.Pool.CPULimit = limit
		if raw, _ := json.Marshal(p.Pool); !strings.Contains(string(raw), name) || strings.Contains(string(raw), "cpu_limit") != (limit > 0) {
			t.Fatal("the pool JSON of limit", limit, string(raw))
		}
	}
}
