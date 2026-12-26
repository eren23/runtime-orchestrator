package program

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestOCIAdmissionHasNoCallerEntrypoint(t *testing.T) {
	raw := `{"version":"oci-step/v1","oci":{"pool_id":"p","pool_revision":"r1","profile_revision":"bounded-v1","image":"example/app@sha256:` + strings.Repeat("a", 64) + `"}}`
	var p Script
	if e := json.Unmarshal([]byte(raw), &p); e != nil {
		t.Fatal(e)
	}
	if e := p.Validate(); e != nil {
		t.Fatalf("approved immutable OCI selection rejected: %v", e)
	}
	for _, mutate := range []func(*Script){func(p *Script) { p.CopyEvent = true }, func(p *Script) { p.OCI.Image = "example/app:latest" }, func(p *Script) { p.OCI.PoolID = "https://evil" }, func(p *Script) { p.OCI = nil }} {
		var q Script
		json.Unmarshal([]byte(raw), &q)
		mutate(&q)
		if q.Validate() == nil {
			t.Fatal("unsafe selection admitted")
		}
	}
}
