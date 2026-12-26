package execution

import (
	"github.com/eren23/runtime-orchestrator/internal/core"
	"math"
	"testing"
)

func TestFiniteLimitsRejectUnsupportedAndOverflow(t *testing.T) {
	if e := DefaultLimits().Validate(); e != nil {
		t.Fatal(e)
	}
	if e := core.MaximumLimits().Validate(); e != nil {
		t.Fatal(e)
	}
	for _, l := range []Limits{{}, {Version: 2}, func() Limits { l := DefaultLimits(); l.Agents = math.MaxInt64; return l }(), func() Limits { l := DefaultLimits(); l.DurationSeconds = -1; return l }(), func() Limits { l := DefaultLimits(); l.PendingEvents = 0; return l }()} {
		if l.Validate() == nil {
			t.Fatal("invalid limits accepted", l)
		}
	}
}
