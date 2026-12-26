package kubernetes

import (
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"slices"
	"time"
)

func (c *Client) Delete(ctx context.Context, p runtimewire.Placement, o runtimewire.Object) (runtimewire.Object, error) {
	return o, core.ErrDenied
} // requires durable termination witness
func (c *Client) remove(ctx context.Context, kind string, m Metadata) error {
	return c.call(ctx, "DELETE", c.path(kind, m.Name), map[string]any{"apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Foreground", "preconditions": map[string]string{"uid": m.UID, "resourceVersion": m.ResourceVersion}}, nil)
}
func (c *Client) Cleanup(ctx context.Context, p runtimewire.Placement, o runtimewire.Object, save func(runtimewire.Object) error) (runtimewire.Object, error) {
	s, e := decode(o)
	if e != nil || s.Version != 1 {
		return o, runtimewire.ErrUnknown
	}
	k, e := target(p, s)
	if e != nil {
		return o, e
	}
	if p.Idle() {
		return c.cleanupIdle(ctx, k, o, s, save)
	}
	// A claimed pool pod can end before its Bind. Its object takes the binding of the attempt with no request to the
	// runner, so the termination evidence names the attempt. Cleanup never claims the execution, so no Execute follows.
	// A warm pod can also end before the Bind of its next step. Its object then names the step before.
	again, e := stale(p, o)
	if e != nil {
		return o, e
	}
	if (s.Phase == "ready" && again) || (p.Pod != "" && s.Phase == "bind_dispatched") {
		o = rebound(p, o)
		s.Phase, o.Pending = "ready", false
		if e = checkpoint(&o, s, save); e != nil {
			return o, e
		}
	}
	// The finalizer PATCH can take effect with a lost reply. The saved phase then stays finalizer_dispatched.
	// A GET that shows the saved pod UID with the finalizer verifies it. Cleanup then saves the phase ready, as
	// Progress does after its verification. It sends no write to the cluster. The store saver accepts a
	// termination only after an object that is not pending.
	if s.Phase == "finalizer_dispatched" && s.Pod.UID != "" {
		if pod, e := c.get(ctx, "pods", s.Pod.Name); e == nil && pod.Metadata.UID == s.Pod.UID && slices.Contains(pod.Metadata.Finalizers, finalizer) {
			s.Phase, s.Pod, o.Pending = "ready", pod.Metadata, false
			if e = checkpoint(&o, s, save); e != nil {
				return o, e
			}
		}
	}
	if s.Phase != "ready" {
		// Cancellation can precede finalizer/identity publication. A saved pod UID alone does
		// not select the delete path. Only reconcile an already-existing exact Sandbox and
		// Secret; never allocate here.
		sandbox, e := c.get(ctx, "sandboxes", name(k))
		if e != nil {
			return o, e
		}
		if !c.matches(k, sandbox) || (s.Sandbox.UID != "" && s.Sandbox.UID != sandbox.Metadata.UID) {
			return o, core.ErrConflict
		}
		secret, e := c.get(ctx, "secrets", name(k))
		if e != nil {
			return o, runtimewire.ErrUnknown
		}
		expected, e := c.secret(k, sandbox.Metadata)
		if e != nil || !secret.Immutable || !owned(secret.Metadata, sandbox.Metadata, "Sandbox") || !equal(secret.Data, expected.Data) || (s.Secret.UID != "" && s.Secret.UID != secret.Metadata.UID) {
			return o, core.ErrConflict
		}
		// The saved pod UID, container ID and finalizer attempts stay in force.
		s.Sandbox, s.Secret = sandbox.Metadata, secret.Metadata
		if s.Phase == "sandbox_dispatched" {
			s.Phase = "secret_dispatched"
		}
		observed, e := c.observe(ctx, p, sandbox, s)
		if e != nil {
			return o, e
		}
		observed.Pending = true
		state, _ := decode(observed)
		if e = checkpoint(&observed, state, save); e != nil {
			return o, e
		}
		// Version1/secret_dispatched can only GET existing resources and install
		// the UID/version guarded evidence finalizer. Create branches are excluded.
		observed, e = c.Progress(ctx, p, observed, save)
		if e != nil {
			return observed, e
		}
		return observed, runtimewire.ErrUnknown
	}
	sandbox, e := c.get(ctx, "sandboxes", s.Sandbox.Name)
	if e == nil {
		if sandbox.Metadata.UID != s.Sandbox.UID || !c.matches(k, sandbox) {
			return o, core.ErrConflict
		}
	} else if !errors.Is(e, core.ErrNotFound) {
		return o, e
	}
	pod, e := c.get(ctx, "pods", s.Pod.Name)
	if e == nil {
		if !safePod(pod.Spec) || !podSubset(c.sandbox(k).Spec["podTemplate"].(map[string]any)["spec"], pod.Spec) || pod.Metadata.UID != s.Pod.UID || !owned(pod.Metadata, s.Sandbox, "Sandbox") || len(pod.Status.ContainerStatuses) != 1 {
			return o, core.ErrConflict
		}
		cs := pod.Status.ContainerStatuses[0]
		if cs.Name != "runner" || cs.ContainerID != s.ContainerID || cs.RestartCount != s.Restarts {
			return o, core.ErrConflict
		}
		if sandbox.Metadata.UID != "" && sandbox.Metadata.DeletionTimestamp == nil {
			if e = c.remove(ctx, "sandboxes", sandbox.Metadata); e != nil {
				return o, e
			}
			return o, runtimewire.ErrUnknown
		}
		if cs.State.Terminated == nil || cs.State.Terminated.FinishedAt.IsZero() {
			return o, runtimewire.ErrUnknown
		}
		nodeName, _ := pod.Spec["nodeName"].(string)
		if nodeName == "" || len(nodeName) > 253 {
			return o, runtimewire.ErrUnknown
		}
		if s.Termination == nil {
			s.Termination = &terminationObservation{PodUID: pod.Metadata.UID, PodName: pod.Metadata.Name, PodResourceVersion: pod.Metadata.ResourceVersion, ContainerName: cs.Name, ContainerID: cs.ContainerID, NodeName: nodeName, RestartCount: cs.RestartCount, FinishedAt: cs.State.Terminated.FinishedAt, ObservedAt: time.Now().UTC()}
			s.Terminated = true
			if e = checkpoint(&o, s, save); e != nil {
				return o, e
			}
		}
		if !validTermination(s) || s.Termination.NodeName != nodeName || !s.Termination.FinishedAt.Equal(cs.State.Terminated.FinishedAt) {
			return o, core.ErrConflict
		}
		index := -1
		for i, f := range pod.Metadata.Finalizers {
			if f == finalizer {
				index = i
			}
		}
		if index >= 0 {
			next := append([]string{}, pod.Metadata.Finalizers[:index]...)
			next = append(next, pod.Metadata.Finalizers[index+1:]...)
			patch := []any{map[string]any{"op": "test", "path": "/metadata/uid", "value": pod.Metadata.UID}, map[string]any{"op": "test", "path": "/metadata/resourceVersion", "value": pod.Metadata.ResourceVersion}, map[string]any{"op": "replace", "path": "/metadata/finalizers", "value": next}}
			if e = c.call(ctx, "PATCH", c.path("pods", pod.Metadata.Name), patch, nil); e != nil {
				return o, e
			}
		}
		return o, runtimewire.ErrUnknown
	}
	if !errors.Is(e, core.ErrNotFound) || !validTermination(s) {
		return o, runtimewire.ErrUnknown
	}
	// Absence confirms residue removal only after independently recorded exact-container termination.
	for _, item := range []struct {
		kind string
		m    Metadata
	}{{"sandboxes", s.Sandbox}, {"secrets", s.Secret}, {"services", s.Service}} {
		if item.m.UID == "" {
			continue
		}
		r, e := c.get(ctx, item.kind, item.m.Name)
		if e == nil {
			if r.Metadata.UID != item.m.UID {
				return o, core.ErrConflict
			}
			return o, runtimewire.ErrUnknown
		}
		if !errors.Is(e, core.ErrNotFound) {
			return o, e
		}
	}
	o.Terminated = true
	o.CleanupComplete = true
	o.BillingFinal = false
	return o, nil
}

// cleanupIdle removes an idle pool pod in each phase, also a pod that never got ready or a Sandbox that was never made.
// An idle runner refuses Execute, so the pod ran no program and needs no termination evidence. The cleanup deletes the
// exact Sandbox, removes the evidence finalizer when no container runs, and ends only when a GET of the Sandbox, the pod,
// the Secret and the Service each gives "not found".
func (c *Client) cleanupIdle(ctx context.Context, k runtimewire.Placement, o runtimewire.Object, s progress, save func(runtimewire.Object) error) (runtimewire.Object, error) {
	n := name(k)
	sandbox, e := c.get(ctx, "sandboxes", n)
	if e == nil {
		if !c.matches(k, sandbox) || (s.Sandbox.UID != "" && s.Sandbox.UID != sandbox.Metadata.UID) {
			return o, core.ErrConflict
		}
		if sandbox.Metadata.DeletionTimestamp == nil {
			if e = c.remove(ctx, "sandboxes", sandbox.Metadata); e != nil {
				return o, e
			}
		}
	} else if !errors.Is(e, core.ErrNotFound) {
		return o, e
	}
	gone := e != nil
	pod, e := c.get(ctx, "pods", n)
	if e == nil {
		index := slices.Index(pod.Metadata.Finalizers, finalizer)
		if index < 0 {
			return o, runtimewire.ErrUnknown
		}
		// The kernel adds the finalizer only after it saved the Sandbox of the pod.
		if s.Sandbox.UID == "" || !owned(pod.Metadata, s.Sandbox, "Sandbox") {
			return o, core.ErrConflict
		}
		// The finalizer goes after the Sandbox delete took effect and while no container runs.
		// ponytail: a waiting container can still start before the pod gets its delete. The pod delete then stops it.
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Running != nil {
				return o, runtimewire.ErrUnknown
			}
		}
		if !gone && sandbox.Metadata.DeletionTimestamp == nil {
			return o, runtimewire.ErrUnknown
		}
		next := slices.Delete(slices.Clone(pod.Metadata.Finalizers), index, index+1)
		patch := []any{map[string]any{"op": "test", "path": "/metadata/uid", "value": pod.Metadata.UID}, map[string]any{"op": "test", "path": "/metadata/resourceVersion", "value": pod.Metadata.ResourceVersion}, map[string]any{"op": "replace", "path": "/metadata/finalizers", "value": next}}
		if e = c.call(ctx, "PATCH", c.path("pods", n), patch, nil); e != nil {
			return o, e
		}
		return o, runtimewire.ErrUnknown
	}
	if !errors.Is(e, core.ErrNotFound) {
		return o, e
	}
	if !gone {
		return o, runtimewire.ErrUnknown
	}
	for _, kind := range []string{"secrets", "services"} {
		if _, e = c.get(ctx, kind, n); e == nil {
			return o, runtimewire.ErrUnknown
		}
		if !errors.Is(e, core.ErrNotFound) {
			return o, e
		}
	}
	s.Absent = true
	o.Pending, o.Terminated, o.CleanupComplete, o.BillingFinal = false, true, true, false
	if e = checkpoint(&o, s, save); e != nil {
		return o, e
	}
	return o, nil
}

// Legacy boolean-only witnesses cannot establish exact termination after disappearance.
func validTermination(s progress) bool {
	v := s.Termination
	return s.Terminated && v != nil && v.PodUID == s.Pod.UID && v.PodName == s.Pod.Name && v.PodResourceVersion != "" && v.ContainerName == "runner" && v.ContainerID == s.ContainerID && v.RestartCount == s.Restarts && v.NodeName != "" && len(v.NodeName) <= 253 && !v.FinishedAt.IsZero() && !v.ObservedAt.IsZero()
}

// ExactTermination validates the private checkpoint produced from authenticated
// Kubernetes reads. It is useful before finalizer/residue removal and billing.
func (c *Client) ExactTermination(p runtimewire.Placement, o runtimewire.Object) bool {
	s, e := decode(o)
	if p.Idle() {
		// An idle pool pod ran no program. The confirmed absence of each of its objects ends it.
		return e == nil && s.Absent && s.Pool != nil && s.Pool.Binding == p.Binding && o.CleanupComplete && o.Terminated
	}
	b := o.Binding
	b.UID = ""
	b.PhysicalUID = ""
	b.BootID = ""
	b.Incarnation = ""
	return e == nil && len(p.Binding.Attempt) == 64 && len(p.InputDigest) == 64 && p.Pool.ProfileValid() && (p.Pool.ProviderBinding == "" || p.Pool.ProviderBinding == c.ConfigurationDigest()) && validTermination(s) && o.ExecutionIdentity == s.ContainerID && b == p.Binding && o.InputDigest == p.InputDigest && o.Binding.UID == s.Sandbox.UID && o.Binding.PhysicalUID == s.Pod.UID && o.Binding.Incarnation != ""
}
