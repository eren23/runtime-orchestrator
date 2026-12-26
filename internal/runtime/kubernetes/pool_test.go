package kubernetes_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
	"time"
)

// poolPod makes one ready pool pod in f and returns its placement, its key and its object.
func poolPod(t *testing.T, f *runtimetest.Kubernetes) (runtimewire.Placement, runtimewire.Object) {
	t.Helper()
	id := strings.Repeat("c", 64)
	pp := placement()
	pp.Binding = runtimewire.Binding{Attempt: id}
	pp.InputDigest = id
	pp.Credential = []byte(strings.Repeat("q", 32))
	pp.Deadline = time.Now().Add(5 * time.Minute)
	var o runtimewire.Object
	o, e := f.Provider.Progress(context.Background(), pp, o, func(runtimewire.Object) error { return nil })
	if e != nil || o.Pending {
		t.Fatal("pool pod", o, e)
	}
	return pp, o
}

// claimed is the step placement of an attempt that claimed the pool pod pp. The pod key stays the key.
func claimed(pp runtimewire.Placement, attempt string) runtimewire.Placement {
	p := placement()
	p.Binding.Attempt = strings.Repeat(attempt, 64)
	p.Pod = pp.Binding.Attempt
	p.Credential = pp.Credential
	return p
}

// Intent: an idle pool pod waits for its claim, so its pod deadline adds IdleSeconds to the exposure. A step pod
// keeps the exposure. Witness: the Sandbox specs that the cluster got.
func TestPoolPodHasIdleDeadline(t *testing.T) {
	f := runtimetest.NewKubernetes(t, noLaunch{})
	f.Distinct = true
	pp, _ := poolPod(t, f)
	p := placement()
	if _, e := f.Provider.Progress(context.Background(), p, runtimewire.Object{}, func(runtimewire.Object) error { return nil }); e != nil {
		t.Fatal(e)
	}
	deadline := func(attempt string) any {
		f.Mu.Lock()
		defer f.Mu.Unlock()
		return f.Objects["sandboxes/rt-"+attempt[:48]]["spec"].(map[string]any)["podTemplate"].(map[string]any)["spec"].(map[string]any)["activeDeadlineSeconds"]
	}
	if got := deadline(pp.Binding.Attempt); got != float64(pp.Pool.ExposureSeconds()+runtimewire.IdleSeconds) {
		t.Fatal("pool pod deadline", got)
	}
	if got := deadline(p.Binding.Attempt); got != float64(p.Pool.ExposureSeconds()) {
		t.Fatal("step pod deadline", got)
	}
}

// Intent: a claimed pool pod gets the binding of its attempt one time. Fault: the reply of the first Bind is lost.
// The saved object has the attempt binding before Bind goes out, and the next call sends the same Bind again.
// A second attempt with the same pod gets a conflict. Witness: the Bind and Execute counts of the runner, the
// termination evidence. Verdict: one binding, no Execute, a confirmed cleanup that names the attempt.
func TestClaimedPoolPodBindsAfterLostReply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := runtimetest.NewKubernetes(t, noLaunch{})
	pp, pool := poolPod(t, f)
	p := claimed(pp, "e")
	var saved runtimewire.Object
	save := func(o runtimewire.Object) error { saved = o; return nil }
	f.Mu.Lock()
	f.LoseBind = true
	f.Mu.Unlock()
	if _, e := f.Provider.Progress(ctx, p, pool, save); e == nil {
		t.Fatal("a lost Bind reply is not uncertain")
	}
	if !saved.Pending || saved.Binding.Attempt != p.Binding.Attempt || !strings.Contains(string(saved.ProviderState), `"bind_dispatched"`) {
		t.Fatal("the binding was not saved before Bind", saved.Pending, saved.Binding, string(saved.ProviderState))
	}
	o, e := f.Provider.Progress(ctx, p, saved, save)
	if e != nil || o.Pending || o.Binding.Attempt != p.Binding.Attempt || o.Binding.PhysicalUID != pool.Binding.PhysicalUID || o.Binding.Incarnation != pool.Binding.Incarnation || o.InputDigest != p.InputDigest {
		t.Fatal("bind", o, e)
	}
	if got, e := f.Provider.InspectOriginal(ctx, p, o); e != nil || got.Binding != o.Binding {
		t.Fatal("inspect", got, e)
	}
	if _, e = f.Provider.Progress(ctx, claimed(pp, "f"), pool, func(runtimewire.Object) error { return nil }); !errors.Is(e, core.ErrConflict) {
		t.Fatal("a second attempt bound the pod", e)
	}
	f.Mu.Lock()
	binds, executes := f.Binds, f.Executes
	f.Mu.Unlock()
	if binds != 3 || executes != 0 {
		t.Fatal(binds, executes)
	}
	for i := 0; i < 4; i++ {
		if o, e = f.Provider.Cleanup(ctx, p, saved, save); e == nil {
			break
		}
	}
	if e != nil || !o.CleanupComplete || !f.Provider.ExactTermination(p, o) || len(f.Objects) != 0 {
		t.Fatal("cleanup", e, o.CleanupComplete, len(f.Objects))
	}
}

// Intent: a claimed pod can end before Bind (a cancel, a crash). Its cleanup sends no Bind and still records the
// termination for the attempt. Verdict: a confirmed cleanup, exact termination for the attempt, no Bind, no residue.
func TestClaimedPoolPodCleanupBeforeBind(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := runtimetest.NewKubernetes(t, noLaunch{})
	pp, saved := poolPod(t, f)
	p := claimed(pp, "e")
	save := func(o runtimewire.Object) error { saved = o; return nil }
	var o runtimewire.Object
	var e error
	for i := 0; i < 4; i++ {
		if o, e = f.Provider.Cleanup(ctx, p, saved, save); e == nil {
			break
		}
	}
	var state map[string]any
	json.Unmarshal(saved.ProviderState, &state)
	if e != nil || !o.CleanupComplete || !f.Provider.ExactTermination(p, o) || f.Binds != 0 || len(f.Objects) != 0 || state["Termination"] == nil {
		t.Fatal("cleanup before bind", e, o.CleanupComplete, f.Binds, len(f.Objects))
	}
}

// idleCleanup runs Cleanup passes on an idle pool pod until one ends with no error.
func idleCleanup(t *testing.T, f *runtimetest.Kubernetes, pp runtimewire.Placement, saved runtimewire.Object) (runtimewire.Object, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	save := func(o runtimewire.Object) error { saved = o; return nil }
	var o runtimewire.Object
	var e error
	for i := 0; i < 20; i++ {
		if o, e = f.Provider.Cleanup(ctx, pp, saved, save); e == nil {
			break
		}
	}
	return o, e
}

// Intent: an idle pool pod that never gets ready is deleted, and its cleanup ends only when the cluster has no object of
// it. The pod ran no program, so it needs no termination evidence. Fault: the Sandbox stays not ready.
// Witness: the DELETE count and the objects of the fixture. Verdict: one DELETE, a confirmed cleanup, no residue.
func TestIdlePoolPodNotReadyIsDeleted(t *testing.T) {
	f := runtimetest.NewKubernetes(t, noLaunch{})
	f.Distinct, f.NotReady, f.GC = true, true, true
	pp := placement()
	id := strings.Repeat("c", 64)
	pp.Binding, pp.InputDigest, pp.Credential = runtimewire.Binding{Attempt: id}, id, []byte(strings.Repeat("q", 32))
	o, e := f.Provider.Progress(context.Background(), pp, runtimewire.Object{}, func(runtimewire.Object) error { return nil })
	if e != nil || !o.Pending {
		t.Fatal("a not ready pod", o.Pending, e)
	}
	o, e = idleCleanup(t, f, pp, o)
	f.Mu.Lock()
	deletes, left := f.StopDeletes, len(f.Objects)
	f.Mu.Unlock()
	if e != nil || !o.CleanupComplete || !o.Terminated || !f.Provider.ExactTermination(pp, o) || deletes != 1 || left != 0 {
		t.Fatal("not ready cleanup", e, o.CleanupComplete, deletes, left)
	}
}

// Intent: an idle pool pod whose Sandbox create was refused (a full quota) has no object in the cluster. Its cleanup
// confirms that the Sandbox, the pod and the Secret are absent. Witness: the requests. Verdict: a confirmed cleanup with
// no write, and a step placement never gets this confirmation.
func TestIdlePoolPodWithNoSandboxIsConfirmed(t *testing.T) {
	f := runtimetest.NewKubernetes(t, noLaunch{})
	f.RefuseSandbox = true
	pp := placement()
	id := strings.Repeat("c", 64)
	pp.Binding, pp.InputDigest, pp.Credential = runtimewire.Binding{Attempt: id}, id, []byte(strings.Repeat("q", 32))
	var saved runtimewire.Object
	if _, e := f.Provider.Progress(context.Background(), pp, saved, func(o runtimewire.Object) error { saved = o; return nil }); e == nil {
		t.Fatal("a refused Sandbox create gave no error")
	}
	o, e := idleCleanup(t, f, pp, saved)
	if e != nil || !o.CleanupComplete || !f.Provider.ExactTermination(pp, o) {
		t.Fatal("no Sandbox cleanup", e, o.CleanupComplete)
	}
	f.Mu.Lock()
	for _, r := range f.Requests {
		if !strings.HasPrefix(r, "GET ") && r != "POST /apis/agents.x-k8s.io/v1beta1/namespaces/workloads/sandboxes" {
			t.Error("a write in the cleanup", r)
		}
	}
	f.Mu.Unlock()
	p := placement()
	if f.Provider.ExactTermination(p, o) {
		t.Fatal("a step placement accepted the absence of an idle pod")
	}
}

// Intent: with foreground deletion, the pod and the Secret go before the Sandbox. The idle cleanup ends only after a
// GET of the Sandbox gives "not found", so the Sandbox controller cannot make a pod after the row is gone.
// Witness: the objects of the fixture when the cleanup ends. Verdict: a confirmed cleanup and no object.
func TestIdlePoolPodCleanupWaitsForTheSandbox(t *testing.T) {
	f := runtimetest.NewKubernetes(t, noLaunch{})
	f.Distinct, f.NotReady, f.GC, f.Foreground = true, true, true, true
	pp := placement()
	id := strings.Repeat("c", 64)
	pp.Binding, pp.InputDigest, pp.Credential = runtimewire.Binding{Attempt: id}, id, []byte(strings.Repeat("q", 32))
	o, e := f.Provider.Progress(context.Background(), pp, runtimewire.Object{}, func(runtimewire.Object) error { return nil })
	if e != nil || !o.Pending {
		t.Fatal("a not ready pod", o.Pending, e)
	}
	o, e = idleCleanup(t, f, pp, o)
	f.Mu.Lock()
	left := len(f.Objects)
	f.Mu.Unlock()
	if e != nil || !o.CleanupComplete || left != 0 {
		t.Fatal("the cleanup ended before the Sandbox was gone", e, o.CleanupComplete, left)
	}
}
