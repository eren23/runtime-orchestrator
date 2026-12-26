package core

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"strings"
	"time"
)

type Limits struct {
	Version         int   `json:"version"`
	Agents          int64 `json:"max_agents"`
	Steps           int64 `json:"per_agent_steps"`
	PendingEvents   int64 `json:"per_agent_pending_events"`
	ArtifactBytes   int64 `json:"per_agent_artifact_bytes"`
	Fanout          int64 `json:"max_actions_per_step"`
	ProgramBytes    int64 `json:"max_program_bytes"`
	EventBytes      int64 `json:"max_event_bytes"`
	StateBytes      int64 `json:"max_state_bytes"`
	ActionBytes     int64 `json:"max_action_bytes"`
	DurationSeconds int64 `json:"duration_seconds"`
}

func DefaultLimits() Limits {
	return Limits{1, 32, 128, 32, 1048576, 8, 32768, 16384, 16384, 65536, 600}
}
func MaximumLimits() Limits {
	return Limits{1, 10000, 10000, 1000, 16777216, 32, 65536, 65536, 65536, 131072, 86400}
}
func (l Limits) Validate() error {
	max := MaximumLimits()
	a := []int64{l.Agents, l.Steps, l.PendingEvents, l.ArtifactBytes, l.Fanout, l.ProgramBytes, l.EventBytes, l.StateBytes, l.ActionBytes, l.DurationSeconds}
	b := []int64{max.Agents, max.Steps, max.PendingEvents, max.ArtifactBytes, max.Fanout, max.ProgramBytes, max.EventBytes, max.StateBytes, max.ActionBytes, max.DurationSeconds}
	if l.Version != 1 {
		return ErrInvalid
	}
	for i, x := range a {
		if x <= 0 || x > b[i] {
			return ErrInvalid
		}
	}
	if l.Agents > math.MaxInt64/l.Steps || l.Agents > math.MaxInt64/l.ArtifactBytes {
		return ErrInvalid
	}
	return nil
}

// Policy is authoritative at command acceptance, not at receipt completion.
type Policy struct {
	CalibrationUnitSHA256 string     `json:"calibration_unit_sha256,omitempty"`
	CalibrationDeadline   *time.Time `json:"calibration_deadline,omitempty"`
	SchemaVersion         int        `json:"schema_version"`
	Revision              uint64     `json:"revision"`
	Paused                bool       `json:"pause_new_admission"`
	Fenced                bool       `json:"fenced"`
	Limits                Limits     `json:"limits"`
	Ceiling               Limits     `json:"ceiling"`
}
type AgentPolicy struct {
	GatewayTargets []string `json:"gateway_targets,omitempty"`
	GatewayUses    int64    `json:"gateway_uses,omitempty"`
	Role           string   `json:"role"`
	Disabled       bool     `json:"disabled"`
	// nil is the explicit default all-same-run route. [] denies all messages.
	Recipients []string `json:"recipients"`
}

func (p AgentPolicy) Allows(kind, recipient string) bool {
	if p.Disabled {
		return false
	}
	if kind == "gateway" {
		if p.Role != "worker" || p.GatewayUses <= 0 {
			return false
		}
		for _, target := range p.GatewayTargets {
			if target == recipient {
				return true
			}
		}
		return false
	}
	if kind == "finish" || kind == "artifact" {
		return p.Role == "worker" || p.Role == "observer"
	}
	if kind != "message" || p.Role != "worker" {
		return false
	}
	if p.Recipients == nil {
		return true
	}
	for _, r := range p.Recipients {
		if r == recipient {
			return true
		}
	}
	return false
}

type AgentPatch struct {
	GatewayTargets *[]string `json:"gateway_targets,omitempty"`
	GatewayUses    *int64    `json:"gateway_uses,omitempty"`
	ID             string    `json:"id"`
	Role           *string   `json:"role,omitempty"`
	Disabled       *bool     `json:"disabled,omitempty"`
	Recipients     *[]string `json:"recipients,omitempty"`
}
type PolicyPatch struct {
	SchemaVersion int              `json:"schema_version"`
	Type          string           `json:"type"`
	Paused        *bool            `json:"pause_new_admission,omitempty"`
	Limits        map[string]int64 `json:"limits,omitempty"`
	Agent         *AgentPatch      `json:"agent,omitempty"`
}

// Strict object walker rejects duplicate keys and null values even for direct
// store callers. HTTP's envelope validation is not the policy authority.
func policyJSON(d *json.Decoder) error {
	t, e := d.Token()
	if e != nil || t == nil {
		return ErrInvalid
	}
	if delim, ok := t.(json.Delim); ok {
		switch delim {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				t, e = d.Token()
				if e != nil {
					return ErrInvalid
				}
				k, ok := t.(string)
				if !ok || seen[k] {
					return ErrInvalid
				}
				seen[k] = true
				if e = policyJSON(d); e != nil {
					return e
				}
			}
		case '[':
			for d.More() {
				if e = policyJSON(d); e != nil {
					return e
				}
			}
		default:
			return ErrInvalid
		}
		_, e = d.Token()
		return e
	}
	return nil
}
func DecodePolicyPatch(b []byte) (PolicyPatch, error) {
	var p PolicyPatch
	var keys map[string]json.RawMessage
	if json.Unmarshal(b, &keys) != nil {
		return p, ErrInvalid
	}
	for k, v := range keys {
		switch k {
		case "schema_version", "type", "pause_new_admission", "limits":
		case "agent":
			var a map[string]json.RawMessage
			if json.Unmarshal(v, &a) != nil {
				return p, ErrInvalid
			}
			for key := range a {
				if key != "id" && key != "role" && key != "disabled" && key != "recipients" && key != "gateway_targets" && key != "gateway_uses" {
					return p, ErrInvalid
				}
			}
		default:
			return p, ErrInvalid
		}
	}
	d := json.NewDecoder(bytes.NewReader(b))
	if policyJSON(d) != nil {
		return p, ErrInvalid
	}
	if _, e := d.Token(); e != io.EOF {
		return p, ErrInvalid
	}
	d = json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if d.Decode(&p) != nil || p.SchemaVersion != 1 || p.Type != "policy.patch" || (p.Paused == nil && p.Limits == nil && p.Agent == nil) {
		return p, ErrInvalid
	}
	if p.Limits != nil {
		if len(p.Limits) == 0 {
			return p, ErrInvalid
		}
		if _, e := p.ApplyLimits(DefaultLimits(), MaximumLimits()); e != nil {
			return p, e
		}
	}
	if a := p.Agent; a != nil {
		if !validID(a.ID) || strings.ContainsAny(a.ID, `/\`) || (a.Role == nil && a.Disabled == nil && a.Recipients == nil && a.GatewayTargets == nil && a.GatewayUses == nil) {
			return p, ErrInvalid
		}
		if a.GatewayUses != nil && (*a.GatewayUses < 0 || *a.GatewayUses > 1000) {
			return p, ErrInvalid
		}
		if a.GatewayTargets != nil {
			if len(*a.GatewayTargets) > 32 {
				return p, ErrInvalid
			}
			seen := map[string]bool{}
			for _, target := range *a.GatewayTargets {
				if !validID(target) || strings.ContainsAny(target, "/:\\?#%") || seen[target] {
					return p, ErrInvalid
				}
				seen[target] = true
			}
		}
		if a.Role != nil && *a.Role != "worker" && *a.Role != "observer" {
			return p, ErrInvalid
		}
		if a.Recipients != nil {
			if len(*a.Recipients) > 1000 {
				return p, ErrInvalid
			}
			seen := map[string]bool{}
			for _, r := range *a.Recipients {
				if !validID(r) || strings.ContainsAny(r, `/\`) || seen[r] {
					return p, ErrInvalid
				}
				seen[r] = true
			}
		}
	}
	return p, nil
}
func (p PolicyPatch) ApplyLimits(current, ceiling Limits) (Limits, error) {
	fields := map[string]*int64{"max_agents": &current.Agents, "per_agent_steps": &current.Steps, "per_agent_pending_events": &current.PendingEvents, "per_agent_artifact_bytes": &current.ArtifactBytes, "max_actions_per_step": &current.Fanout, "max_program_bytes": &current.ProgramBytes, "max_event_bytes": &current.EventBytes, "max_state_bytes": &current.StateBytes, "max_action_bytes": &current.ActionBytes, "duration_seconds": &current.DurationSeconds}
	for key, value := range p.Limits {
		ptr := fields[key]
		if ptr == nil || value <= 0 {
			return current, ErrInvalid
		}
		*ptr = value
	}
	if e := current.Validate(); e != nil {
		return current, e
	}
	a, _ := json.Marshal(current)
	b, _ := json.Marshal(ceiling)
	var av, bv map[string]int64
	json.Unmarshal(a, &av)
	json.Unmarshal(b, &bv)
	for k, v := range av {
		if v > bv[k] {
			return current, ErrInvalid
		}
	}
	return current, nil
}
