package postgres

import (
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/execution"
	"github.com/eren23/runtime-orchestrator/internal/program"
)

// JSON values have exact accepted byte identity, including insignificant
// whitespace. Separate byte fields prevent encoding/json compacting RawMessage.
func registrationBytes(r execution.Registration) []byte {
	messages := make([][]byte, len(r.Program.Actions))
	for i, a := range r.Program.Actions {
		messages[i] = []byte(a.Message)
	}
	b, _ := json.Marshal(struct {
		Request        execution.Registration
		Initial, State []byte
		Messages       [][]byte
	}{r, []byte(r.InitialState), []byte(r.Program.State), messages})
	return b
}

type submissionRecord struct {
	Request execution.Submission
	Data    []byte
}

func submissionBytes(s execution.Submission) []byte {
	b, _ := json.Marshal(submissionRecord{s, []byte(s.Data)})
	return b
}
func decodeSubmission(b []byte) (execution.Submission, error) {
	var r submissionRecord
	e := json.Unmarshal(b, &r)
	r.Request.Data = append(json.RawMessage(nil), r.Data...)
	return r.Request, e
}

// Message actions must retain the source event bytes across the durable action
// payload, too. RawMessage alone would compact/escape them on journal insertion.
// Embedded Action fields keep prior payloads readable; old records without the
// supplement retain their recorded Message value.
type actionRecord struct {
	program.Action
	MessageBytes []byte `json:",omitempty"`
}

func actionBytes(a program.Action) []byte {
	r := actionRecord{Action: a}
	if a.Message != nil {
		r.MessageBytes = append([]byte(nil), a.Message...)
		r.Message = nil
	}
	b, _ := json.Marshal(r)
	return b
}
func decodeAction(b []byte) (program.Action, error) {
	var r actionRecord
	e := json.Unmarshal(b, &r)
	if r.MessageBytes != nil {
		r.Message = append(json.RawMessage(nil), r.MessageBytes...)
	}
	if (r.Kind == "gateway" || r.Kind == "artifact") && string(r.Message) == "null" {
		r.Message = nil
	}
	return r.Action, e
}
