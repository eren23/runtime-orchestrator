package kubernetes

import (
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"strings"
	"testing"
)

func TestV2WorkspaceProfileIsExplicitAndLegacyTemplateUnchanged(t *testing.T) {
	c := &Client{config: Config{RuntimeClass: "gvisor", Architecture: "arm64"}}
	p := runtimewire.Placement{Binding: runtimewire.Binding{Attempt: strings.Repeat("a", 64)}, Pool: runtimewire.Pool{StepVersion: 2}}
	v2, _ := json.Marshal(c.sandbox(p))
	for _, want := range []string{`"medium":"Memory"`, `"sizeLimit":"16Mi"`, `"CHOWN"`, `"--step-version=2"`} {
		if !strings.Contains(string(v2), want) {
			t.Fatalf("missing v2 contract %s", want)
		}
	}
	p.Pool.StepVersion = 0
	v1, _ := json.Marshal(c.sandbox(p))
	for _, forbidden := range []string{`"medium":"Memory"`, `"--step-version=2"`} {
		if strings.Contains(string(v1), forbidden) {
			t.Fatal("legacy template changed", forbidden)
		}
	}
}
