package postgres

import (
	"bytes"
	"encoding/json"
	"errors"

	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

const decisionInputLimit = 262144
const decisionOutputLimit = 131072

var errLegacyDecision = errors.New("legacy journal lacks exact byte evidence")

// Version the private bytea payload, not the SQL row: retained row_to_json hashes
// must remain valid. The transport supplements carry authoritative JSON bytes.
type decisionEnvelope struct {
	JournalVersion  int
	Value           json.RawMessage
	ProgramState    []byte   `json:",omitempty"`
	ProgramMessages [][]byte `json:",omitempty"`
}

func decisionInputBytes(in program.Input) []byte {
	envelope := decisionEnvelope{JournalVersion: 1}
	if in.Program != nil {
		p := *in.Program
		p.Actions = append([]program.Instruction(nil), p.Actions...)
		envelope.ProgramState = bytes.Clone(p.State)
		p.State = nil
		envelope.ProgramMessages = make([][]byte, len(p.Actions))
		for i := range p.Actions {
			envelope.ProgramMessages[i] = bytes.Clone(p.Actions[i].Message)
			p.Actions[i].Message = nil
		}
		in.Program = &p
	}
	envelope.Value = runtimewire.InputBytes(in)
	b, _ := json.Marshal(envelope)
	return b
}
func decisionOutputBytes(out program.Output) []byte {
	b, _ := json.Marshal(decisionEnvelope{JournalVersion: 1, Value: runtimewire.OutputBytes(out)})
	return b
}
func decisionPayload(b []byte, limit int) ([]byte, bool, error) {
	if len(b) > limit || !json.Valid(b) {
		return nil, false, core.ErrInvalid
	}
	var header struct{ JournalVersion *int }
	if e := json.Unmarshal(b, &header); e != nil {
		return nil, false, e
	}
	if header.JournalVersion == nil {
		return b, false, nil
	}
	if *header.JournalVersion != 1 {
		return nil, false, core.ErrInvalid
	}
	var envelope decisionEnvelope
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.DisallowUnknownFields()
	if e := decoder.Decode(&envelope); e != nil {
		return nil, false, e
	}
	return envelope.Value, true, nil
}
func decodeDecisionInput(b []byte) (in program.Input, exact bool, err error) {
	payload, exact, err := decisionPayload(b, runtimewire.MaxJournalInputV2)
	if err != nil {
		return in, false, err
	}
	if !exact {
		err = json.Unmarshal(payload, &in)
	} else {
		in, err = runtimewire.DecodeInput(payload)
		if err == nil && in.Program != nil {
			var envelope decisionEnvelope
			if err = json.Unmarshal(b, &envelope); err == nil {
				in.Program.State = envelope.ProgramState
				if len(envelope.ProgramMessages) != len(in.Program.Actions) {
					return in, exact, core.ErrInvalid
				}
				for i := range in.Program.Actions {
					in.Program.Actions[i].Message = envelope.ProgramMessages[i]
				}
			}
		}
	}
	if err == nil {
		err = in.Validate()
		if len(b) > journalInputLimit(in.Version) {
			err = core.ErrInvalid
		}
	}
	// Only the canonical versioned encoding is accepted. This rejects missing,
	// extra, duplicated or inconsistent supplements instead of guessing bytes.
	if err == nil && exact && !bytes.Equal(b, decisionInputBytes(in)) {
		err = core.ErrInvalid
	}
	return in, exact, err
}
func decodeDecisionOutput(b []byte) (out program.Output, exact bool, err error) {
	payload, exact, err := decisionPayload(b, runtimewire.MaxJournalOutputV2)
	if err != nil {
		return out, false, err
	}
	if !exact {
		err = json.Unmarshal(payload, &out)
		// Legacy encoding/json wrote absent RawMessages as null, including finish.
		for i := range out.Actions {
			if out.Actions[i].Kind != "message" && bytes.Equal(out.Actions[i].Message, []byte("null")) {
				out.Actions[i].Message = nil
			}
		}
	} else {
		out, err = runtimewire.DecodeOutput(payload)
	}
	if err == nil {
		err = out.Validate()
		if len(b) > journalOutputLimit(out.Version) {
			err = core.ErrInvalid
		}
	}
	if err == nil && exact && !bytes.Equal(b, decisionOutputBytes(out)) {
		err = core.ErrInvalid
	}
	return out, exact, err
}

func journalInputLimit(version int) int {
	if version == 2 {
		return runtimewire.MaxJournalInputV2
	}
	return decisionInputLimit
}
func journalOutputLimit(version int) int {
	if version == 2 {
		return runtimewire.MaxJournalOutputV2
	}
	return decisionOutputLimit
}
