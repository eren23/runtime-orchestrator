package kubernetes

import (
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
	"time"
)

// Local protocol validation only: an internally self-consistent opaque provider
// checkpoint must still name the originally bound execution/container identity.
func TestExactTerminationRejectsSuccessorAndWrongBindings(t *testing.T) {
	c := &Client{}
	p := runtimewire.Placement{Binding: runtimewire.Binding{Organization: "org", Run: "run", Agent: "a", Attempt: strings.Repeat("a", 64)}, InputDigest: strings.Repeat("d", 64), Pool: runtimewire.Pool{ProgressVersion: 1, ProvisionSeconds: 60, Seconds: 15}}
	o := runtimewire.Object{Binding: p.Binding, InputDigest: p.InputDigest, ExecutionIdentity: "container-1"}
	o.Binding.UID = "sandbox-1"
	o.Binding.PhysicalUID = "pod-1"
	o.Binding.Incarnation = "boot-1"
	s := progress{Version: 1, Sandbox: Metadata{UID: "sandbox-1"}, Pod: Metadata{Name: "pod", UID: "pod-1"}, ContainerID: "container-1", Terminated: true, Termination: &terminationObservation{PodUID: "pod-1", PodName: "pod", PodResourceVersion: "9", ContainerName: "runner", ContainerID: "container-1", NodeName: "node", FinishedAt: time.Now().Add(-time.Second), ObservedAt: time.Now()}}
	o.ProviderState, _ = json.Marshal(s)
	if !c.ExactTermination(p, o) {
		t.Fatal("positive exact checkpoint rejected")
	}
	for _, kind := range []string{"scope", "uid", "digest", "container", "restart", "successor"} {
		t.Run(kind, func(t *testing.T) {
			bad := o
			state := s
			term := *s.Termination
			state.Termination = &term
			switch kind {
			case "scope":
				bad.Binding.Run = "other"
			case "uid":
				bad.Binding.PhysicalUID = "replacement"
			case "digest":
				bad.InputDigest = strings.Repeat("e", 64)
			case "container":
				state.Termination.ContainerID = "other"
			case "restart":
				state.Termination.RestartCount = 1
			case "successor":
				state.ContainerID = "successor"
				state.Termination.ContainerID = "successor"
			}
			bad.ProviderState, _ = json.Marshal(state)
			if c.ExactTermination(p, bad) {
				t.Fatal("accepted wrong termination", kind)
			}
		})
	}
}
