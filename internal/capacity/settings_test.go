package capacity

import (
	"testing"
	"time"
)

// Intent: a load test changes the limits of the execution role with no new build.
// Fault: a value out of range, or text that is not a number, starts a role with a limit that nobody chose.
// Verdict: no variable gives the values of the load test (512 slots, a gate of 64, a gap of 250 ms, a wait of 2 s).
// A valid value replaces one field. Each bad value stops the start.
func TestExecutionSettingsComeFromTheEnvironment(t *testing.T) {
	env := map[string]string{}
	get := func(name string) string { return env[name] }
	s, err := ParseExecutionSettings(get)
	if err != nil || s != (ExecutionSettings{Slots: 512, Gate: 64, Poll: 250 * time.Millisecond, Wait: 2 * time.Second}) {
		t.Fatalf("defaults %+v %v", s, err)
	}
	env = map[string]string{"ORCHESTRATOR_EXECUTION_SLOTS": "512", "ORCHESTRATOR_EXECUTION_GATE": "64", "ORCHESTRATOR_PROGRESS_POLL": "250ms", "ORCHESTRATOR_PROGRESS_WAIT": "3s"}
	s, err = ParseExecutionSettings(get)
	if err != nil || s != (ExecutionSettings{Slots: 512, Gate: 64, Poll: 250 * time.Millisecond, Wait: 3 * time.Second}) {
		t.Fatalf("override %+v %v", s, err)
	}
	for name, bad := range map[string][]string{
		"ORCHESTRATOR_EXECUTION_SLOTS": {"15", "1025", "x", "16.5"},
		"ORCHESTRATOR_EXECUTION_GATE":  {"15", "257", "18", ""},
		"ORCHESTRATOR_PROGRESS_POLL":   {"49ms", "2001ms", "500"},
		"ORCHESTRATOR_PROGRESS_WAIT":   {"99ms", "3001ms", "2"},
	} {
		for _, value := range bad {
			if name == "ORCHESTRATOR_EXECUTION_GATE" && value == "" {
				continue
			}
			env = map[string]string{name: value}
			if s, err := ParseExecutionSettings(get); err == nil {
				t.Errorf("%s=%q started with %+v", name, value, s)
			}
		}
	}
	// A gate above the slots lets one tenant take each slot. A wait below the gap turns off the wait.
	for _, bad := range []map[string]string{
		{"ORCHESTRATOR_EXECUTION_SLOTS": "32"},
		{"ORCHESTRATOR_EXECUTION_SLOTS": "32", "ORCHESTRATOR_EXECUTION_GATE": "64"},
		{"ORCHESTRATOR_PROGRESS_POLL": "500ms", "ORCHESTRATOR_PROGRESS_WAIT": "400ms"},
		{"ORCHESTRATOR_PROGRESS_POLL": "2s", "ORCHESTRATOR_PROGRESS_WAIT": "1900ms"},
	} {
		env = bad
		if s, err := ParseExecutionSettings(get); err == nil {
			t.Errorf("%v started with %+v", bad, s)
		}
	}
}

// Old manifests can select on or off. Reject other values and keep the same polling settings.
func TestRetiredOptionsKeepPolling(t *testing.T) {
	defaults, err := ParseExecutionSettings(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"ORCHESTRATOR_READY_NOTIFY", "ORCHESTRATOR_REPLY_MERGE"} {
		for _, value := range []string{"on", "off", "invalid"} {
			got, err := ParseExecutionSettings(func(name string) string {
				if name == key {
					return value
				}
				return ""
			})
			if (err != nil) != (value == "invalid") || err == nil && got != defaults {
				t.Errorf("%s=%s changed polling or validation: %+v %v", key, value, got, err)
			}
		}
	}
}

// A bad setting must leave its default in place. The error must identify the setting.
func TestBoundedSetting(t *testing.T) {
	for _, raw := range []string{"", "49ms", "bad", "50ms", "2s", "2001ms"} {
		poll := time.Second
		err := bounded(func(string) string { return raw }, "poll", &poll, 50*time.Millisecond, 2*time.Second, time.ParseDuration, "a duration")
		switch raw {
		case "":
			if err != nil || poll != time.Second {
				t.Fatal(raw, poll, err)
			}
		case "50ms", "2s":
			if err != nil || poll.String() != raw {
				t.Fatal(raw, poll, err)
			}
		default:
			if err == nil || err.Error() != "poll must be a duration from 50ms to 2s" || poll != time.Second {
				t.Fatal(raw, poll, err)
			}
		}
	}
}
