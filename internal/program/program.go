// Package program defines bounded versioned proposals, never arbitrary host code.
package program

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"math"
	"strings"
)

const Version = 1

type Event struct {
	ID, Kind string
	Data     json.RawMessage
}
type Artifact struct {
	ID, Digest string
	Size       int64
}
type Action struct {
	ID, Kind, Recipient string
	Message             json.RawMessage
	Artifact            *Artifact
	Content             []byte
	MediaType           string
	Gateway             *Gateway `json:",omitempty"`
}
type Input struct {
	PublicationReceipt                         []byte  `json:",omitempty"`
	MessageSender                              string  `json:",omitempty"` // the agent that sent the message event, from the dispatch
	InputManifest                              []byte  `json:",omitempty"`
	Program                                    *Script `json:",omitempty"`
	ProgramDigest, ProgramVersion              string
	ActivationGeneration, StateVersion, Cursor uint64
	Version                                    int
	Scope                                      core.Scope
	AgentID, ActivationID, DecisionID          string
	Event                                      Event
	State                                      json.RawMessage
	PolicyRevision                             uint64
	CellID                                     string
	RoutingGeneration                          uint64
}
type Output struct {
	Version           int    `json:",omitempty"`
	NextInputManifest []byte `json:"next_input_manifest,omitempty"`
	State             json.RawMessage
	Actions           []Action
}

func validJSON(v json.RawMessage) bool { return len(v) <= 65536 && json.Valid(v) }
func id(s string) bool {
	return len(s) > 0 && len(s) <= 128 && strings.TrimSpace(s) == s && strings.IndexFunc(s, func(r rune) bool { return r < 32 || r == 127 }) < 0
}
func (i Input) Validate() error {
	if i.Version == 2 {
		if len(i.PublicationReceipt) > 8192 || i.ProgramVersion != "oci-step/v2" || len(i.State) > MaxStateV2 || len(i.Event.Data) > MaxEventV2 || len(i.InputManifest) == 0 || len(i.InputManifest) > MaxBodyV2 {
			return core.ErrInvalid
		}
	} else if i.InputManifest != nil || i.PublicationReceipt != nil {
		return core.ErrInvalid
	}
	if i.MessageSender != "" && (i.Version != 2 || i.Event.Kind != "message" || !SafeID(i.MessageSender)) {
		return core.ErrInvalid
	}
	if len(i.Event.Kind) > 128 || len(i.ProgramDigest) != 64 || !id(i.ProgramVersion) || i.ActivationGeneration == 0 || i.ActivationGeneration > math.MaxInt64 || i.StateVersion > math.MaxInt64 || i.Cursor > math.MaxInt64 || i.PolicyRevision > math.MaxInt64 || i.RoutingGeneration > math.MaxInt64 || (i.Version != Version && i.Version != 2) || !id(i.Scope.OrganizationID) || !id(i.Scope.ExperimentID) || !id(i.AgentID) || !id(i.ActivationID) || !id(i.DecisionID) || !id(i.Event.ID) || !id(i.CellID) || i.PolicyRevision == 0 || i.RoutingGeneration == 0 || !validJSON(i.State) || !validJSON(i.Event.Data) {
		return core.ErrInvalid
	}
	if _, e := hex.DecodeString(i.ProgramDigest); e != nil {
		return core.ErrInvalid
	}
	return nil
}
func (o Output) validEnvelope() bool {
	if !validJSON(o.State) || len(o.Actions) > 32 {
		return false
	}
	if o.Version == 2 {
		return (o.NextInputManifest == nil || len(o.NextInputManifest) > 0) && len(o.State) <= MaxStateV2 && len(o.NextInputManifest) <= MaxBodyV2
	}
	return o.Version == 0 && o.NextInputManifest == nil
}

func (o Output) Validate() error {
	if !o.validEnvelope() {
		return core.ErrInvalid
	}
	total := 0
	seen := map[string]bool{}
	for _, a := range o.Actions {
		body := a.variant(o.Version == 2)
		if !id(a.ID) || seen[a.ID] || body == nil {
			return core.ErrInvalid
		}
		seen[a.ID] = true
		total += body.bodyBytes()
	}
	if o.Version == 2 && total > MaxBodyV2 {
		return core.ErrInvalid
	}
	if b, _ := json.Marshal(o); o.Version != 2 && len(b) > 131072 {
		return core.ErrInvalid
	}
	return nil
}
func DecisionID(activation string, cursor uint64) string {
	return Digest([]byte(fmt.Sprintf("%d:%s:%d", len(activation), activation, cursor)))
}

// Scripted is a trusted development driver: copy the event into saved state.
// It has no network, shell, model, plugin or other external-effect operation.
type Scripted struct{}

func (Scripted) Step(ctx context.Context, in Input) (Output, error) {
	if e := ctx.Err(); e != nil {
		return Output{}, e
	}
	if in.ProgramVersion != "scripted/v1" {
		return Output{}, fmt.Errorf("unsupported development program version")
	}
	if e := in.Validate(); e != nil {
		return Output{}, e
	}
	if in.Program == nil {
		return Output{State: append(json.RawMessage(nil), in.Event.Data...)}, nil
	}
	if e := in.Program.Validate(); e != nil {
		return Output{}, e
	}
	out := Output{State: append(json.RawMessage(nil), in.Program.State...)}
	if in.Program.CopyEvent {
		out.State = append(json.RawMessage(nil), in.Event.Data...)
	}
	for _, i := range in.Program.Actions {
		a := Action{Kind: i.Kind, Recipient: i.Recipient, Message: i.Message, Content: i.Content, MediaType: i.MediaType}
		if i.FromEvent {
			if i.Kind == "message" {
				a.Message = append(json.RawMessage(nil), in.Event.Data...)
			} else {
				a.Content = append([]byte(nil), in.Event.Data...)
			}
		}
		if i.Kind == "artifact" {
			a.Artifact = &Artifact{ID: ActionID(in.DecisionID, len(out.Actions)), Digest: Digest(a.Content), Size: int64(len(a.Content))}
		}
		out.Actions = append(out.Actions, a)
	}
	return out, nil
}

func ActionID(decision string, index int) string {
	return Digest([]byte(fmt.Sprintf("%d:%s:%d", len(decision), decision, index)))
}

type Gateway struct {
	Target    string      `json:"target_id"`
	Revision  string      `json:"target_revision"`
	Arguments []byte      `json:"arguments"`
	Maximum   core.Budget `json:"maximum_exposure"`
}

func (g Gateway) Validate() error {
	if !SafeID(g.Target) || !SafeID(g.Revision) || len(g.Arguments) > 16384 || !json.Valid(g.Arguments) || g.Maximum.Tokens < 0 || g.Maximum.Micros <= 0 {
		return core.ErrInvalid
	}
	return nil
}
