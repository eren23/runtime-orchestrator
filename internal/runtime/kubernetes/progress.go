package kubernetes

import (
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"net"
)

// A provider-observed not-ready Sandbox is expected provisioning, but does not
// admit a replacement for any previously bound physical/runner incarnation.
func pendingReadiness(p runtimewire.Placement, sandbox Resource, s progress) runtimewire.Object {
	b := p.Binding
	b.UID = sandbox.Metadata.UID
	b.PhysicalUID = s.Pod.UID
	s.Sandbox = sandbox.Metadata
	raw, _ := json.Marshal(s)
	return runtimewire.Object{Binding: b, InputDigest: p.InputDigest, Pending: true, ProviderState: raw}
}

func (c *Client) pendingPod(p runtimewire.Placement, sandbox Resource, s progress, pod Resource) (runtimewire.Object, bool, error) {
	var empty runtimewire.Object
	k, e := target(p, s)
	if e != nil {
		return empty, false, e
	}
	expected := c.sandbox(k).Spec["podTemplate"].(map[string]any)["spec"].(map[string]any)
	if !podSubset(expected, pod.Spec) || !safePod(pod.Spec) || (s.Pod.UID != "" && s.Pod.UID != pod.Metadata.UID) || len(pod.Status.ContainerStatuses) > 1 {
		return empty, false, core.ErrConflict
	}
	pending := net.ParseIP(pod.Status.PodIP) == nil || len(pod.Status.ContainerStatuses) == 0
	if len(pod.Status.ContainerStatuses) == 1 {
		status := pod.Status.ContainerStatuses[0]
		if status.Name != "runner" || (s.ContainerID != "" && (s.ContainerID != status.ContainerID || s.Restarts != status.RestartCount)) {
			return empty, false, core.ErrConflict
		}
		if status.State.Terminated != nil {
			return empty, false, runtimewire.ErrUnknown
		}
		pending = pending || status.ContainerID == "" || status.State.Running == nil
		s.ContainerID = status.ContainerID
		s.Restarts = status.RestartCount
	} else if s.ContainerID != "" {
		return empty, false, runtimewire.ErrUnknown
	}
	if !pending {
		return empty, false, nil
	}
	s.Pod = pod.Metadata
	return pendingReadiness(p, sandbox, s), true, nil
}
