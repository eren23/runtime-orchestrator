package kubernetes_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
	"time"
)

type noLaunch struct{}

func (noLaunch) Run(context.Context, []byte, int) ([]byte, error) { return []byte(`{}`), nil }
func placement() runtimewire.Placement {
	return runtimewire.Placement{Binding: runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: strings.Repeat("a", 64)}, Pool: runtimewire.Pool{Image: "x/y@sha256:" + strings.Repeat("b", 64), CPU: 100, Memory: 64 << 20, ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15, Maximum: core.Budget{Micros: 10}}, InputDigest: strings.Repeat("d", 64), Credential: []byte(strings.Repeat("k", 32)), Deadline: time.Now().Add(time.Minute)}
}
func TestLostFinalizerPatchAndReplacementNeverAdopted(t *testing.T) {
	f := runtimetest.NewKubernetes(t, noLaunch{})
	f.LosePatch = true
	p := placement()
	var saved runtimewire.Object
	save := func(o runtimewire.Object) error { saved = o; return nil }
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, e := f.Provider.Progress(ctx, p, saved, save); e == nil {
		t.Fatal("lost patch not uncertain")
	}
	o, e := f.Provider.Progress(ctx, p, saved, save)
	if e != nil || o.Pending {
		t.Fatal(o, e)
	}
	f.Mu.Lock()
	key := "pods/rt-" + p.Binding.Attempt[:48]
	pod := f.Objects[key]
	m := pod["metadata"].(map[string]any)
	m["uid"] = "replacement"
	before := len(f.Requests)
	f.Mu.Unlock()
	if _, e = f.Provider.Cleanup(ctx, p, o, save); !errors.Is(e, core.ErrConflict) {
		t.Fatal("replacement cleanup", e)
	}
	f.Mu.Lock()
	for _, r := range f.Requests[before:] {
		if strings.HasPrefix(r, "PATCH ") || strings.HasPrefix(r, "DELETE ") {
			t.Fatal("replacement mutated", r)
		}
	}
	m["uid"] = "pod-uid"
	f.Mu.Unlock()
}
func TestObjectAbsenceWithoutTerminationRemainsUnknown(t *testing.T) {
	f := runtimetest.NewKubernetes(t, noLaunch{})
	p := placement()
	var saved runtimewire.Object
	save := func(o runtimewire.Object) error { saved = o; return nil }
	o, e := f.Provider.Progress(context.Background(), p, saved, save)
	if e != nil {
		t.Fatal(e)
	}
	f.Mu.Lock()
	f.Objects = map[string]map[string]any{}
	f.Mu.Unlock()
	// A legacy boolean does not upgrade missing exact observation into authority.
	var state map[string]any
	if e = json.Unmarshal(o.ProviderState, &state); e != nil {
		t.Fatal(e)
	}
	state["Terminated"] = true
	o.ProviderState, e = json.Marshal(state)
	if e != nil {
		t.Fatal(e)
	}
	o, e = f.Provider.Cleanup(context.Background(), p, o, save)
	if e == nil || o.Terminated || o.BillingFinal {
		t.Fatal("absence fabricated evidence", o, e)
	}
}

func TestInjectedGroupOrSamePodContainerRestartIsRejected(t *testing.T) {
	for _, fault := range []string{"group", "container"} {
		t.Run(fault, func(t *testing.T) {
			f := runtimetest.NewKubernetes(t, noLaunch{})
			p := placement()
			var saved runtimewire.Object
			save := func(o runtimewire.Object) error { saved = o; return nil }
			o, e := f.Provider.Progress(context.Background(), p, saved, save)
			if e != nil {
				t.Fatal(e)
			}
			f.Mu.Lock()
			pod := f.Objects["pods/rt-"+p.Binding.Attempt[:48]]
			if fault == "group" {
				pod["spec"].(map[string]any)["securityContext"] = map[string]any{"fsGroup": 65532}
			} else {
				pod["status"].(map[string]any)["containerStatuses"].([]any)[0].(map[string]any)["containerID"] = "new-container"
			}
			f.Mu.Unlock()
			if _, e = f.Provider.Progress(context.Background(), p, o, save); e == nil {
				t.Fatal("unsafe incarnation admitted")
			}
			if f.Executes != 0 {
				t.Fatal("unexpected Execute")
			}
		})
	}
}

func TestLostFinalizerRemovalRetainsWitnessAndForeignFinalizer(t *testing.T) {
	for _, foreign := range []bool{false, true} {
		t.Run(fmt.Sprint(foreign), func(t *testing.T) {
			f := runtimetest.NewKubernetes(t, noLaunch{})
			p := placement()
			var saved runtimewire.Object
			save := func(o runtimewire.Object) error { saved = o; return nil }
			if _, e := f.Provider.Progress(context.Background(), p, saved, save); e != nil {
				t.Fatal(e)
			}
			f.Mu.Lock()
			f.LoseRemove = true
			if foreign {
				m := f.Objects["pods/rt-"+p.Binding.Attempt[:48]]["metadata"].(map[string]any)
				m["finalizers"] = append(m["finalizers"].([]any), "foreign.example/retain")
			}
			f.Mu.Unlock()
			for i := 0; i < 2; i++ {
				if _, e := f.Provider.Cleanup(context.Background(), p, saved, save); e == nil {
					t.Fatal("cleanup reported early")
				}
			}
			o, e := f.Provider.Cleanup(context.Background(), p, saved, save)
			if foreign {
				if e == nil || o.CleanupComplete {
					t.Fatal("foreign finalizer bypassed")
				}
				f.Mu.Lock()
				m := f.Objects["pods/rt-"+p.Binding.Attempt[:48]]["metadata"].(map[string]any)
				if len(m["finalizers"].([]any)) != 1 || m["finalizers"].([]any)[0] != "foreign.example/retain" {
					t.Fatal(m)
				}
				f.Mu.Unlock()
			} else if e != nil || !o.Terminated || !o.CleanupComplete || o.BillingFinal {
				t.Fatal(o, e)
			}
		})
	}
}

func TestFinalizerResourceVersionConflictCanStartBoundedNewOperation(t *testing.T) {
	for _, mode := range []string{"conflict", "exhausted", "ambiguous"} {
		t.Run(mode, func(t *testing.T) {
			f := runtimetest.NewKubernetes(t, noLaunch{})
			switch mode {
			case "conflict":
				f.ConflictAdds = 1
			case "exhausted":
				f.ConflictAdds = 99
			case "ambiguous":
				f.AmbiguousAdd = true
			}
			p := placement()
			var saved runtimewire.Object
			save := func(o runtimewire.Object) error { saved = o; return nil }
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			// A definitive rejection has no effect on the pod. The object stays pending, and the caller observes
			// it again. An error here makes the store stop the step, so the next operation can never start.
			first, e := f.Provider.Progress(ctx, p, saved, save)
			if mode == "ambiguous" {
				if e == nil {
					t.Fatal("fault missing")
				}
			} else if e != nil || !first.Pending || !strings.Contains(string(saved.ProviderState), `"finalizer_rejected"`) {
				t.Fatal("a rejected finalizer patch must leave a pending object and no error", e, first.Pending, string(saved.ProviderState))
			}
			if mode == "conflict" {
				o, e := f.Provider.Progress(ctx, p, saved, save)
				if e != nil || o.Pending {
					t.Fatal("definitive rejection permanently stranded bootstrap", e)
				}
				if f.AddPatches != 2 {
					t.Fatal("expected two distinct guarded operations", f.AddPatches)
				}
			} else {
				for i := 0; i < 5; i++ {
					if o, e := f.Provider.Progress(ctx, p, saved, save); e == nil && !o.Pending {
						t.Fatal("uncertain/exhausted became ready")
					}
				}
				want := 3
				if mode == "ambiguous" {
					want = 1
				}
				if f.AddPatches != want {
					t.Fatal("wrong durable operation budget", f.AddPatches, want)
				}
				// After the last permitted operation, and for an operation with an unknown result, the result is unknown.
				// It is not a pending object with no error: that result has no bound for the caller.
				if _, e := f.Provider.Progress(ctx, p, saved, save); !errors.Is(e, runtimewire.ErrUnknown) {
					t.Fatal("an exhausted or unresolved finalizer operation must give an unknown result", e)
				}
			}
		})
	}
}

func TestProgressPendingReadinessThenExactIncarnation(t *testing.T) {
	f := runtimetest.NewKubernetes(t, noLaunch{})
	p := placement()
	f.LoseSecret = true
	var saved runtimewire.Object
	save := func(o runtimewire.Object) error { saved = o; return nil }
	if _, e := f.Provider.Progress(context.Background(), p, saved, save); e == nil {
		t.Fatal("lost secret reply seam absent")
	}
	f.Mu.Lock()
	sb := f.Objects["sandboxes/rt-"+p.Binding.Attempt[:48]]
	sb["status"].(map[string]any)["conditions"] = []any{}
	f.Mu.Unlock()
	o, e := f.Provider.Progress(context.Background(), p, saved, save)
	if e != nil || !o.Pending || o.Binding.UID == "" {
		t.Fatal("readiness pending rejected", o.Pending, e)
	}
	f.Mu.Lock()
	generation := sb["metadata"].(map[string]any)["generation"]
	sb["status"].(map[string]any)["conditions"] = []any{map[string]any{"type": "Ready", "status": "True", "observedGeneration": generation}}
	f.Mu.Unlock()
	o, e = f.Provider.Progress(context.Background(), p, saved, save)
	if e != nil || o.Pending || o.Binding.BootID == "" {
		t.Fatal("ready not collected", o.Pending, e)
	}
	f.Mu.Lock()
	before := len(f.Requests)
	sb["metadata"].(map[string]any)["uid"] = "replacement"
	f.Mu.Unlock()
	if _, e = f.Provider.Progress(context.Background(), p, saved, save); !errors.Is(e, core.ErrConflict) {
		t.Fatal("replacement adopted", e)
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	for _, r := range f.Requests[before:] {
		if strings.HasPrefix(r, "POST ") || strings.HasPrefix(r, "PATCH ") {
			t.Fatal("replacement mutated", r)
		}
	}
}

func TestProgressPodStartupIsPendingAndCannotAdoptReplacement(t *testing.T) {
	for _, mode := range []string{"pod_ip", "container"} {
		t.Run(mode, func(t *testing.T) {
			f := runtimetest.NewKubernetes(t, noLaunch{})
			p := placement()
			f.LoseSecret = true
			var saved runtimewire.Object
			save := func(o runtimewire.Object) error { saved = o; return nil }
			if _, e := f.Provider.Progress(context.Background(), p, saved, save); e == nil {
				t.Fatal("lost reply absent")
			}
			f.Mu.Lock()
			pod := f.Objects["pods/rt-"+p.Binding.Attempt[:48]]
			status := pod["status"].(map[string]any)
			priorIP := status["podIP"]
			priorStatus := status["containerStatuses"]
			if mode == "pod_ip" {
				status["podIP"] = ""
			} else {
				status["containerStatuses"] = []any{}
			}
			f.Mu.Unlock()
			o, e := f.Provider.Progress(context.Background(), p, saved, save)
			if e != nil || !o.Pending || o.Binding.PhysicalUID == "" {
				t.Fatal("expected bound pending pod", o.Pending, e)
			}
			f.Mu.Lock()
			status["podIP"] = priorIP
			status["containerStatuses"] = priorStatus
			pod["metadata"].(map[string]any)["uid"] = "replacement"
			f.Mu.Unlock()
			if _, e = f.Provider.Progress(context.Background(), p, saved, save); !errors.Is(e, core.ErrConflict) {
				t.Fatal("pending replaced pod adopted", e)
			}
		})
	}
}

func TestMemoryNotMultipleOfMiBSendsNoCreate(t *testing.T) {
	for _, memory := range []int64{100000000, 64<<20 + 1024} {
		f := runtimetest.NewKubernetes(t, noLaunch{})
		p := placement()
		p.Pool.Memory = memory
		saves := 0
		_, e := f.Provider.Progress(context.Background(), p, runtimewire.Object{}, func(runtimewire.Object) error { saves++; return nil })
		f.Mu.Lock()
		creates, requests := f.Creates, len(f.Requests)
		f.Mu.Unlock()
		if !errors.Is(e, core.ErrInvalid) || creates != 0 || requests != 0 || saves != 0 {
			t.Errorf("memory %d: error=%v creates=%d requests=%d saves=%d", memory, e, creates, requests, saves)
		}
	}
}

// pendingStart gives the saved state of an attempt that stopped before the state ready. Progress version 1 saves
// the pod UID while the pod is pending. mode selects what was absent at that time: "pod_ip", "container" or "none".
// With "none" the saved state has no pod identity. The pod runs again when the function returns.
func pendingStart(t *testing.T, f *runtimetest.Kubernetes, p runtimewire.Placement, mode string) (*runtimewire.Object, func(runtimewire.Object) error) {
	t.Helper()
	saved := &runtimewire.Object{}
	save := func(o runtimewire.Object) error { *saved = o; return nil }
	f.LoseSecret = true
	if _, e := f.Provider.Progress(context.Background(), p, *saved, save); e == nil {
		t.Fatal("lost reply absent")
	}
	if mode == "none" {
		return saved, save
	}
	f.Mu.Lock()
	status := f.Objects["pods/rt-"+p.Binding.Attempt[:48]]["status"].(map[string]any)
	priorIP, priorStatus := status["podIP"], status["containerStatuses"]
	if mode == "pod_ip" {
		status["podIP"] = ""
	} else {
		status["containerStatuses"] = []any{}
	}
	f.Mu.Unlock()
	if o, e := f.Provider.Progress(context.Background(), p, *saved, save); e != nil || !o.Pending || o.Binding.PhysicalUID == "" {
		t.Fatal("expected bound pending pod", o.Pending, e)
	}
	f.Mu.Lock()
	status["podIP"], status["containerStatuses"] = priorIP, priorStatus
	f.Mu.Unlock()
	return saved, save
}

// A saved pod UID is not a verified finalizer. Only the state ready has one. A cleanup of an attempt that is
// not ready must install and verify the finalizer before it deletes the Sandbox. If not, the termination
// evidence goes away with the pod.
func TestCleanupOfPendingPodInstallsFinalizerBeforeDelete(t *testing.T) {
	for _, mode := range []string{"pod_ip", "container"} {
		t.Run(mode, func(t *testing.T) {
			f := runtimetest.NewKubernetes(t, noLaunch{})
			p := placement()
			saved, save := pendingStart(t, f, p, mode)
			f.Mu.Lock()
			before := len(f.Requests)
			f.Mu.Unlock()
			var o runtimewire.Object
			var e error
			for pass := 1; pass <= 6; pass++ {
				if o, e = f.Provider.Cleanup(context.Background(), p, *saved, save); e == nil {
					break
				}
				if errors.Is(e, core.ErrConflict) {
					t.Fatalf("pass %d: the original pod is a conflict", pass)
				}
			}
			f.Mu.Lock()
			defer f.Mu.Unlock()
			patch, remove := -1, -1
			for i, r := range f.Requests[before:] {
				if patch < 0 && strings.HasPrefix(r, "PATCH ") {
					patch = i
				}
				if remove < 0 && strings.HasPrefix(r, "DELETE ") {
					remove = i
				}
			}
			if patch < 0 || remove < patch {
				t.Fatalf("the DELETE came with no finalizer PATCH before it: request index of PATCH=%d, of DELETE=%d", patch, remove)
			}
			if e != nil || !o.Terminated || !o.CleanupComplete || !f.Provider.ExactTermination(p, o) || len(f.Objects) != 0 {
				t.Fatal("no exact termination", e, o.Terminated, o.CleanupComplete, len(f.Objects))
			}
		})
	}
}

// Guard: a Sandbox with a new UID is not the saved Sandbox. A cleanup before the state ready gives a conflict
// and sends no write, with or without a saved pod identity.
func TestCleanupBeforeReadyNeverAdoptsReplacedSandbox(t *testing.T) {
	for _, mode := range []string{"none", "pod_ip"} {
		t.Run("saved pod identity "+mode, func(t *testing.T) {
			f := runtimetest.NewKubernetes(t, noLaunch{})
			p := placement()
			saved, save := pendingStart(t, f, p, mode)
			f.Mu.Lock()
			f.Objects["sandboxes/rt-"+p.Binding.Attempt[:48]]["metadata"].(map[string]any)["uid"] = "replacement"
			before := len(f.Requests)
			f.Mu.Unlock()
			if _, e := f.Provider.Cleanup(context.Background(), p, *saved, save); !errors.Is(e, core.ErrConflict) {
				t.Fatal("replacement cleanup", e)
			}
			f.Mu.Lock()
			defer f.Mu.Unlock()
			for _, r := range f.Requests[before:] {
				if !strings.HasPrefix(r, "GET ") {
					t.Fatal("replacement mutated", r)
				}
			}
		})
	}
}

// A Secret with a new UID is not the saved Secret, also when its data and its owner are equal. Progress gives a
// conflict for it. A cleanup before the state ready gives the same conflict and sends no write.
func TestCleanupBeforeReadyNeverAdoptsReplacedSecret(t *testing.T) {
	f := runtimetest.NewKubernetes(t, noLaunch{})
	p := placement()
	saved, save := pendingStart(t, f, p, "pod_ip")
	f.Mu.Lock()
	f.Objects["secrets/rt-"+p.Binding.Attempt[:48]]["metadata"].(map[string]any)["uid"] = "replacement"
	before := len(f.Requests)
	f.Mu.Unlock()
	if _, e := f.Provider.Progress(context.Background(), p, *saved, save); !errors.Is(e, core.ErrConflict) {
		t.Fatal("control: replacement progress", e)
	}
	if _, e := f.Provider.Cleanup(context.Background(), p, *saved, save); !errors.Is(e, core.ErrConflict) {
		t.Fatal("replacement cleanup", e)
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	for _, r := range f.Requests[before:] {
		if !strings.HasPrefix(r, "GET ") {
			t.Fatal("replacement mutated", r)
		}
	}
}

// The finalizer PATCH took effect and its reply was lost, so the saved phase is finalizer_dispatched. Then the
// saved container stops. The pod keeps its exact identity, and the finalizer holds it. A GET that shows the saved
// pod UID with the finalizer verifies the finalizer. The cleanup must prove the termination and send no new
// finalizer PATCH.
func TestCleanupAfterLostFinalizerReplyProvesTermination(t *testing.T) {
	p := placement()
	f := runtimetest.NewKubernetes(t, noLaunch{})
	f.LosePatch = true
	var saved runtimewire.Object
	save := func(o runtimewire.Object) error { saved = o; return nil }
	if _, e := f.Provider.Progress(context.Background(), p, saved, save); e == nil {
		t.Fatal("lost reply absent")
	}
	f.Mu.Lock()
	pod := f.Objects["pods/rt-"+p.Binding.Attempt[:48]]
	finalizers := fmt.Sprint(pod["metadata"].(map[string]any)["finalizers"])
	status := pod["status"].(map[string]any)["containerStatuses"].([]any)[0].(map[string]any)
	status["state"] = map[string]any{"terminated": map[string]any{"finishedAt": time.Now().UTC().Format(time.RFC3339Nano)}}
	f.Mu.Unlock()
	if !strings.Contains(string(saved.ProviderState), `"finalizer_dispatched"`) || !strings.Contains(finalizers, "runtime") {
		t.Fatal("control: the PATCH did not take effect with a lost reply", string(saved.ProviderState), finalizers)
	}
	var o runtimewire.Object
	var e error
	passes := 0
	for passes < 6 {
		passes++
		if o, e = f.Provider.Cleanup(context.Background(), p, saved, save); e == nil {
			break
		}
	}
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if e != nil || !o.Terminated || !o.CleanupComplete || !f.Provider.ExactTermination(p, o) || len(f.Objects) != 0 {
		t.Fatalf("the cleanup did not prove the termination: passes=%d error=%v terminated=%v complete=%v objects=%d", passes, e, o.Terminated, o.CleanupComplete, len(f.Objects))
	}
	if f.AddPatches != 1 {
		t.Fatal("the cleanup sent a new finalizer PATCH", f.AddPatches)
	}
}
