package capacity

import (
	"fmt"
	"strconv"
	"time"
)

// ExecutionSettings are the limits of the execution role. A load test can set them without a new build.
// ponytail: four environment variables, read one time when the role starts. A bad value stops the start.
// The defaults come from a load test. The values before that test were 16 slots, a gate of 16 and a gap of 500 ms.
// With 16 slots the progress reads that wait filled the slots, and steps failed at 100 at one time.
type ExecutionSettings struct {
	Slots int           // Temporal activity slots that the two execution workers share
	Gate  int           // reads and dispatches at one time. Each tenant gets a quarter.
	Poll  time.Duration // gap between two progress reads in one activity
	Wait  time.Duration // time that one activity waits for progress before it returns to the workflow
}

func bounded[T int | time.Duration](get func(string) string, name string, value *T, low, high T, parse func(string) (T, error), kind string) error {
	raw := get(name)
	if raw == "" {
		return nil
	}
	n, err := parse(raw)
	if err != nil || n < low || n > high {
		return fmt.Errorf("%s must be %s from %v to %v", name, kind, low, high)
	}
	*value = n
	return nil
}

func ParseExecutionSettings(get func(string) string) (ExecutionSettings, error) {
	s := ExecutionSettings{Slots: 512, Gate: 64, Poll: 250 * time.Millisecond, Wait: 2 * time.Second}
	// The last read can start at the end of the wait. It has 5 s for the provider and the runner, and the database work
	// before and after that window has no own limit. A wait of 3 s keeps 2 s of the StartToClose timeout of 10 s for it.
	for _, err := range []error{
		bounded(get, "ORCHESTRATOR_EXECUTION_SLOTS", &s.Slots, 16, 1024, strconv.Atoi, "an integer"),
		bounded(get, "ORCHESTRATOR_EXECUTION_GATE", &s.Gate, 16, 256, strconv.Atoi, "an integer"),
		bounded(get, "ORCHESTRATOR_PROGRESS_POLL", &s.Poll, 50*time.Millisecond, 2*time.Second, time.ParseDuration, "a duration"),
		bounded(get, "ORCHESTRATOR_PROGRESS_WAIT", &s.Wait, 100*time.Millisecond, 3*time.Second, time.ParseDuration, "a duration"),
	} {
		if err != nil {
			return s, err
		}
	}
	// Validate old configurations during upgrades. Both modes now use the same polling loop.
	for _, key := range []string{"ORCHESTRATOR_READY_NOTIFY", "ORCHESTRATOR_REPLY_MERGE"} {
		if v := get(key); v != "" && v != "off" && v != "on" {
			return s, fmt.Errorf("%s must be on or off", key)
		}
	}
	if s.Gate%4 != 0 {
		return s, fmt.Errorf("ORCHESTRATOR_EXECUTION_GATE must be a multiple of 4")
	}
	// A tenant gets a quarter of the gate. With a gate above the slots, one tenant could fill each slot.
	if s.Gate > s.Slots {
		return s, fmt.Errorf("ORCHESTRATOR_EXECUTION_GATE must not be more than ORCHESTRATOR_EXECUTION_SLOTS")
	}
	if s.Wait < s.Poll {
		return s, fmt.Errorf("ORCHESTRATOR_PROGRESS_WAIT must not be less than ORCHESTRATOR_PROGRESS_POLL")
	}
	return s, nil
}
