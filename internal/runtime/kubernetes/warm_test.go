package kubernetes_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimetest"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
	"time"
)

// warmPod makes one ready pod of a pool with start "warm" in f.
func warmPod(t *testing.T, f *runtimetest.Kubernetes) (runtimewire.Placement, runtimewire.Object) {
	t.Helper()
	id := strings.Repeat("w", 64)
	pp := placement()
	pp.Pool.Start, pp.Pool.PoolSize = "warm", 1
	pp.Binding = runtimewire.Binding{Attempt: id}
	pp.InputDigest = id
	pp.Credential = []byte(strings.Repeat("q", 32))
	pp.Deadline = time.Now().Add(time.Duration(pp.Pool.IdleLife()) * time.Second)
	o, e := f.Provider.Progress(context.Background(), pp, runtimewire.Object{}, func(runtimewire.Object) error { return nil })
	if e != nil || o.Pending {
		t.Fatal("warm pod", o, e)
	}
	return pp, o
}

// warmStep is the placement of step n of agent a in run r on the warm pod pp.
func warmStep(pp runtimewire.Placement, run, agent, n string) runtimewire.Placement {
	p := claimed(pp, n)
	p.Pool = pp.Pool
	p.Binding.Run, p.Binding.Agent = run, agent
	p.InputDigest = program.Digest([]byte(`{}`))
	return p
}

// secretConfig gives config.json of the Secret of the pod with the attempt attempt.
func secretConfig(t *testing.T, f *runtimetest.Kubernetes, attempt string) string {
	t.Helper()
	f.Mu.Lock()
	defer f.Mu.Unlock()
	raw, e := base64.StdEncoding.DecodeString(f.Objects["secrets/rt-"+attempt[:48]]["data"].(map[string]any)["config.json"].(string))
	if e != nil {
		t.Fatal(e)
	}
	return string(raw)
}

// Intent: a pod of a pool with start "warm" lives for the steps of one agent, and its runner binds again.
// Witness: the Sandbox spec and the Secret that the cluster got. Verdict: activeDeadlineSeconds is WarmSeconds and
// config.json has Warm. A pool with start "pool" keeps exposure + IdleSeconds and a config.json with no Warm.
func TestWarmPoolPodLivesForTheAgent(t *testing.T) {
	f := runtimetest.NewKubernetes(t, noLaunch{})
	f.Distinct = true
	wp, _ := warmPod(t, f)
	pp, _ := poolPod(t, f)
	deadline := func(attempt string) any {
		f.Mu.Lock()
		defer f.Mu.Unlock()
		return f.Objects["sandboxes/rt-"+attempt[:48]]["spec"].(map[string]any)["podTemplate"].(map[string]any)["spec"].(map[string]any)["activeDeadlineSeconds"]
	}
	if got := deadline(wp.Binding.Attempt); got != float64(runtimewire.WarmSeconds) || wp.Pool.IdleLife() != runtimewire.WarmSeconds {
		t.Fatal("warm pod deadline", got)
	}
	if got := deadline(pp.Binding.Attempt); got != float64(pp.Pool.ExposureSeconds()+runtimewire.IdleSeconds) || pp.Pool.IdleLife() != pp.Pool.ExposureSeconds()+runtimewire.IdleSeconds {
		t.Fatal("pool pod deadline", got)
	}
	if c := secretConfig(t, f, wp.Binding.Attempt); !strings.Contains(c, `"Warm":true`) {
		t.Fatal("the warm runner does not know its mode", c)
	}
	if c := secretConfig(t, f, pp.Binding.Attempt); strings.Contains(c, "Warm") {
		t.Fatal("the pool Secret changed", c)
	}
}

// Intent: a warm pod serves the next step of the same agent only. Preconditions: step 1 of agent a ran on the pod.
// Actions: Progress and Cleanup with the object of step 1 for step 2 of agent a, for agent b and for another run.
// Witness: the Bind count of the runner and the saved objects. Invariant: an object of another owner gets a conflict
// with no request to the runner. Verdict: step 2 of agent a gets the pod, and its cleanup names step 2.
func TestWarmPodRefusesAnotherOwner(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	f := runtimetest.NewKubernetes(t, noLaunch{})
	pp, pool := warmPod(t, f)
	save := func(runtimewire.Object) error { return nil }
	one := warmStep(pp, "r", "a", "e")
	o, e := f.Provider.Progress(ctx, one, pool, save)
	if e == nil {
		o, e = f.Provider.Progress(ctx, one, o, save)
	}
	if e != nil || o.Pending || o.Binding.Attempt != one.Binding.Attempt {
		t.Fatal("step one", o, e)
	}
	input := []byte(`{}`)
	client := runtimewire.Client{URL: o.RunnerURL, HTTP: f.Provider.RunnerHTTP(), Key: one.Credential}
	if out, e := client.Call(ctx, "Execute", runtimewire.ExecuteRequest{Binding: o.Binding, Digest: one.InputDigest, Input: input, Deadline: time.Now().Add(time.Minute), OutputLimit: 65536}); e != nil || out.State != "completed" {
		t.Fatal("execute step one", out, e)
	}
	held := o
	held.ExecutionDeadline, held.ExecutionStartedAt = nil, nil
	binds := func() int { f.Mu.Lock(); defer f.Mu.Unlock(); return f.Binds }
	before := binds()
	for _, other := range []runtimewire.Placement{warmStep(pp, "r", "b", "f"), warmStep(pp, "r2", "a", "f")} {
		if _, e := f.Provider.Progress(ctx, other, held, save); !errors.Is(e, core.ErrConflict) {
			t.Fatal("another owner took the pod", other.Binding, e)
		}
		if _, e := f.Provider.Cleanup(ctx, other, held, save); !errors.Is(e, core.ErrConflict) {
			t.Fatal("another owner cleaned up the pod", other.Binding, e)
		}
	}
	if binds() != before {
		t.Fatal("a Bind went out for another owner", binds()-before)
	}
	two := warmStep(pp, "r", "a", "f")
	var saved runtimewire.Object
	keep := func(o runtimewire.Object) error { saved = o; return nil }
	o, e = f.Provider.Progress(ctx, two, held, keep)
	if e == nil && o.Pending {
		o, e = f.Provider.Progress(ctx, two, o, keep)
	}
	if e != nil || o.Pending || o.Binding.Attempt != two.Binding.Attempt || o.Binding.PhysicalUID != pool.Binding.PhysicalUID || o.Binding.Incarnation != pool.Binding.Incarnation || binds() != before+1 {
		t.Fatal("step two", o, e, binds()-before)
	}
	var st struct{ Phase string }
	json.Unmarshal(saved.ProviderState, &st)
	if st.Phase != "ready" {
		t.Fatal("phase", st.Phase)
	}
	for i := 0; i < 4; i++ {
		if o, e = f.Provider.Cleanup(ctx, two, o, keep); e == nil {
			break
		}
	}
	if e != nil || !o.CleanupComplete || !f.Provider.ExactTermination(two, o) || len(f.Objects) != 0 {
		t.Fatal("cleanup", e, o.CleanupComplete, len(f.Objects))
	}
}
