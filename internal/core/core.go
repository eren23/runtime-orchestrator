// Package core defines the deterministic control and liability contracts.
// Store implementations must atomically commit each mutation with its event;
// Accept must also commit its receipt, policy fence and outbox intent together.
// Authentication establishes the organization before invoking this package.
package core

import (
	"context"
	"errors"
	"time"
)

var (
	ErrPolicyChanged = errors.New("policy changed")
	ErrNotFound      = errors.New("not found")
	ErrConflict      = errors.New("conflict")
	ErrDenied        = errors.New("denied")
	ErrInvalid       = errors.New("invalid")
	ErrExhausted     = errors.New("exhausted")
)

type Scope struct{ OrganizationID, ExperimentID string }

// Budget uses integer tokens and monetary micro-units. Zero is a zero cap.
type Budget struct{ Tokens, Micros int64 }
type Experiment struct {
	Scope                 Scope
	Revision              uint64
	Fenced                bool
	Paused                bool
	Limit, Reserved, Used Budget
}
type CommandKind string

const (
	CommandUpdate CommandKind = "update"
	CommandCancel CommandKind = "cancel"
	CommandRevoke CommandKind = "revoke"
)

type Command struct {
	OperationID, IdempotencyKey string
	Kind                        CommandKind
	ExpectedRevision            uint64
	Payload                     []byte
}

// Decode a policy patch only after the store checks the operation for replay.
type CommandChange interface{ policyEffect() string }
type PolicyUpdate []byte
type Fence struct{}

func (PolicyUpdate) policyEffect() string { return "policy/v1" }
func (Fence) policyEffect() string        { return "fence" }

func (c Command) Change() CommandChange {
	if !validID(c.OperationID) || !validID(c.IdempotencyKey) || len(c.Payload) > 65536 {
		return nil
	}
	switch c.Kind {
	case CommandUpdate:
		return PolicyUpdate(c.Payload)
	case CommandCancel, CommandRevoke:
		return Fence{}
	}
	return nil
}

func (c Command) AcceptedReceipt(revision uint64, change CommandChange) Receipt {
	return Receipt{OperationID: c.OperationID, Revision: revision, State: Accepted, PolicyEffect: change.policyEffect()}
}

type CommandState string

const (
	Accepted  CommandState = "accepted"
	Applied   CommandState = "applied"
	Completed CommandState = "completed"
)

type Receipt struct {
	PolicyEffect string
	OperationID  string
	Revision     uint64
	State        CommandState
}
type Event struct {
	Sequence          uint64
	Kind, OperationID string
	Payload           []byte
}
type PageRequest struct {
	Cursor string
	Limit  int
}
type ExperimentPage struct {
	Items []Experiment
	Next  string
}
type EventPage struct {
	Items []Event
	Next  string
}

// Claim is a fenced delivery token. Lease validity is [claim time, Until).
type Claim struct {
	SchedulingVersion  int `json:",omitempty"`
	OperationID, Owner string
	Generation         uint64
	AcquiredAt, Until  time.Time
	Command            Command
}
type EffectState string

const (
	Reserved   EffectState = "reserved"
	Dispatched EffectState = "dispatched"
	Unknown    EffectState = "unknown"
	Succeeded  EffectState = "succeeded"
	Failed     EffectState = "failed"
)

type EffectRequest struct {
	OperationID      string
	ExpectedRevision uint64
	Maximum          Budget
	Payload          []byte
}
type Effect struct {
	Request EffectRequest
	State   EffectState
	Actual  Budget
}

// Store operates on bounded individual records, never population snapshots.
// Unknown outcomes retain the entire maximum until a definitive settlement.
// Deduplication alone does not guarantee exactly-once external execution.
type Store interface {
	Create(context.Context, Scope, Budget) (Experiment, error)
	Get(context.Context, Scope) (Experiment, error)
	List(context.Context, string, PageRequest) (ExperimentPage, error)
	Events(context.Context, Scope, PageRequest) (EventPage, error)
	Accept(context.Context, Scope, Command) (Receipt, error)
	Receipt(context.Context, Scope, string) (Receipt, error)
	Advance(context.Context, Scope, string, CommandState) error
	Claim(context.Context, Scope, string, time.Time, time.Duration) (Claim, error)
	Ack(context.Context, Scope, Claim, time.Time) error
	Reserve(context.Context, Scope, EffectRequest) (Effect, error)
	GetEffect(context.Context, Scope, string) (Effect, error)
	Dispatch(context.Context, Scope, string, uint64) error
	MarkUnknown(context.Context, Scope, string) error
	Settle(context.Context, Scope, string, EffectState, Budget) error
}
