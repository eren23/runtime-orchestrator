// Package recovery describes protected deployment authority and narrow repairs.
// Evidence authenticates a trusted operator procedure, not external reality.
package recovery

import (
	"github.com/eren23/runtime-orchestrator/internal/core"
	"time"
)

type Evidence struct {
	Generation   uint64     `json:"generation"`
	Reference    string     `json:"reference"`
	Kind         string     `json:"kind"`
	Issuer       string     `json:"issuer"`
	Source       string     `json:"source"`
	Digest       string     `json:"digest"`
	Deployment   string     `json:"deployment"`
	Epoch        uint64     `json:"epoch"`
	Scope        core.Scope `json:"scope"`
	Agent        string     `json:"agent,omitempty"`
	Attempt      string     `json:"attempt,omitempty"`
	State        string     `json:"state,omitempty"`
	AuthorityIDs []string   `json:"authority_ids"`
	Coverage     []string   `json:"coverage"`
	ExpiresAt    time.Time  `json:"expires_at"`
}

type Activation struct {
	Deployment string     `json:"deployment"`
	Epoch      uint64     `json:"epoch"`
	Namespace  string     `json:"namespace"`
	Evidence   []Evidence `json:"evidence"`
}

type Install struct {
	Activation    Activation `json:"activation"`
	ExpectedEpoch uint64     `json:"expected_epoch"`
	Mode          string     `json:"mode"`
	Actor         string     `json:"actor"`
	Reason        string     `json:"reason"`
}

type State struct {
	Generation uint64 `json:"generation"`
	Epoch      uint64 `json:"epoch"`
	Deployment string `json:"deployment"`
	Namespace  string `json:"admission_namespace"`
	Held       bool   `json:"held"`
	Reason     string `json:"reason"`
}

type Command struct {
	ExpectedGeneration uint64     `json:"expected_generation"`
	OperationID        string     `json:"operation_id"`
	IdempotencyKey     string     `json:"idempotency_key"`
	ExpectedEpoch      uint64     `json:"expected_epoch"`
	Action             string     `json:"action"`
	Reason             string     `json:"reason"`
	EvidenceReference  string     `json:"evidence_reference"`
	Scope              core.Scope `json:"scope"`
	Agent              string     `json:"agent,omitempty"`
	ID                 string     `json:"id,omitempty"`
	Attempt            string     `json:"attempt,omitempty"`
	ExpectedState      string     `json:"expected_state,omitempty"`
	Allowance          int        `json:"allowance,omitempty"`
}

type Receipt struct {
	Generation  uint64    `json:"generation"`
	OperationID string    `json:"operation_id"`
	Action      string    `json:"action"`
	Actor       string    `json:"actor"`
	Epoch       uint64    `json:"epoch"`
	State       string    `json:"state"`
	Allowance   int       `json:"allowance"`
	RecordedAt  time.Time `json:"recorded_at"`
}
