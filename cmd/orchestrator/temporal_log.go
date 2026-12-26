package main

import "log"

// Never forward SDK text or key/value arguments: either may contain workflow
// input, credentials, endpoint URLs or arbitrary error strings. Known SDK events
// retain actionable categories; unexpected events still retain level/visibility.
// Fixed records bound both work per event and emitted bytes.
func temporalDiagnostic(level, message string) {
	category := "sdk_diagnostic"
	if len(message) <= 128 {
		switch message {
		case "Failed to poll for task.", "Failed to poll for task", "Poller failed":
			category = "poll_failure"
		case "Workflow panic", "Workflow execution failed", "Workflow task failed", "Workflow Task processing failed.", "Workflow task processing panic.", "Failed to process workflow task.":
			category = "workflow_failure"
		case "Activity panic", "Activity error.", "Activity task failed", "LocalActivity panic.":
			category = "activity_failure"
		}
	}
	log.Printf("temporal level=%s category=%s details=redacted", level, category)
}
