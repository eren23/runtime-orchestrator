package execution

import (
	"context"
	"testing"
	"time"

	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

// Intent: the gap between two progress reads and the wait of one activity come from the settings of the role.
// Fault: a fixed gap of 500 ms adds up to 500 ms after each end of a phase, and a fixed wait of 2 s ends
// the activity in the middle of a step. Witness: the clock and the count of reads of the store double.
// Verdict: with a gap of 100 ms and a wait of 1 s, a step that ends after 700 ms completes in the first
// activity, less than 150 ms after its end, and the activity reads at most 1 + 2*10 times.
func TestScheduledActivityUsesTheGapAndTheWaitOfTheRole(t *testing.T) {
	origin := time.Now()
	p := runtimewire.Progress{Version: 1, State: runtimewire.Running, Phase: "execution", StartedAt: origin, Deadline: origin.Add(15 * time.Second)}
	s := &scheduledProgressStore{}
	s.observe = func() (runtimewire.Progress, error) {
		if time.Since(origin) >= 700*time.Millisecond {
			p.State = runtimewire.Completed
		}
		return p, nil
	}
	result, err := (&Activities{Store: s, Poll: 100 * time.Millisecond, Wait: time.Second}).ExecutionDecideScheduled(context.Background(), scheduledProgressInput())
	elapsed := time.Since(origin)
	if err != nil || result.Progress.State != runtimewire.Completed || s.recorded != 1 {
		t.Fatal("the step did not complete in the first activity", result, err, s.recorded)
	}
	if elapsed > 850*time.Millisecond || s.reads > 21 {
		t.Fatal("the activity saw the end late or read too often", elapsed, s.reads)
	}
	t.Logf("end seen after %v with %d reads", elapsed, s.reads)
}
