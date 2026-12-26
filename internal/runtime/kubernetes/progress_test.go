package kubernetes

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"testing"
)

func TestProgressReadinessPendingPreservesIdentity(t *testing.T) {
	c := &Client{}
	p := runtimewire.Placement{Pool: runtimewire.Pool{ProgressVersion: 1}, Binding: runtimewire.Binding{Organization: "o", Run: "r", Agent: "a", Attempt: "attempt"}, InputDigest: "digest"}
	sb := Resource{Metadata: Metadata{UID: "uid", Generation: 1}}
	// A ready signal for the previous generation must leave this attempt pending.
	if err := json.Unmarshal([]byte(`{"status":{"conditions":[{"type":"Ready","status":"True","observedGeneration":0}]}}`), &sb); err != nil {
		t.Fatal(err)
	}
	state := progress{Version: 1, Phase: "secret_dispatched", Sandbox: sb.Metadata}
	o, e := c.observe(context.Background(), p, sb, state)
	if e != nil || !o.Pending || o.Binding.UID != "uid" || o.InputDigest != "digest" {
		t.Fatal("readiness became uncertainty/conflict", o, e)
	}
}
