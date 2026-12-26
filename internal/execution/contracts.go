// Package execution connects the public declarative program contract to durable
// agent activations. PostgreSQL is authority; Temporal owns progression.
package execution

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"math"
	"time"
)

type Limits = core.Limits

func DefaultLimits() Limits { return core.DefaultLimits() }

type Registration struct {
	ProgressVersion  int             `json:"progress_version,omitempty"`
	Version          int             `json:"version"`
	OperationID      string          `json:"operation_id"`
	IdempotencyKey   string          `json:"idempotency_key"`
	ExpectedRevision uint64          `json:"expected_revision"`
	AgentID          string          `json:"agent_id"`
	Program          program.Script  `json:"program"`
	ProgramDigest    string          `json:"program_digest,omitempty"`
	InitialState     json.RawMessage `json:"initial_state"`
}

func (r Registration) Validate() error {
	if r.Program.Version == "oci-step/v2" {
		if len(r.InitialState) > program.MaxStateV2 {
			return core.ErrInvalid
		}
		if _, err := DecodeInputManifest(r.Program.InputManifest); err != nil {
			return err
		}
	}

	if (r.ProgressVersion != 0 && r.ProgressVersion != 1) || r.Version != 1 || !program.SafeID(r.AgentID) || !program.SafeID(r.OperationID) || !program.SafeID(r.IdempotencyKey) || r.ExpectedRevision == 0 || r.ExpectedRevision > math.MaxInt64 || (r.ProgramDigest != "" && r.ProgramDigest != r.Program.Digest()) || len(r.InitialState) > 65536 || !json.Valid(r.InitialState) {
		return core.ErrInvalid
	}
	return r.Program.Validate()
}

type Submission struct {
	Version          int             `json:"version"`
	EventID          string          `json:"event_id"`
	ExpectedRevision uint64          `json:"expected_revision"`
	Kind             string          `json:"kind"`
	Data             json.RawMessage `json:"data"`
}

func (s Submission) Validate() error {
	if s.Version != 1 || !program.SafeID(s.EventID) || !program.SafeID(s.Kind) || s.ExpectedRevision == 0 || s.ExpectedRevision > math.MaxInt64 || !json.Valid(s.Data) || len(s.Data) > 65536 {
		return core.ErrInvalid
	}
	return nil
}

type Receipt struct {
	ProgramDigest string `json:"program_digest,omitempty"`
	Namespace     string `json:"namespace"`
	ID            string `json:"id"`
	AgentID       string `json:"agent_id"`
	State         string `json:"state"`
	Sequence      uint64 `json:"sequence"`
	Generation    uint64 `json:"activation_generation"`
	Sender        string `json:"sender,omitempty"` // the agent that sent a message event. Only the dispatch of a message sets it
}
type Agent struct {
	Policy                 core.AgentPolicy `json:"policy"`
	PolicyRevision         uint64           `json:"policy_revision"`
	ObservedRevision       uint64           `json:"observed_policy_revision"`
	RemainingSteps         int64            `json:"remaining_steps"`
	RemainingArtifactBytes int64            `json:"remaining_artifact_bytes"`
	Paused                 bool             `json:"pause_new_admission"`

	ID                string          `json:"agent_id"`
	ProgramDigest     string          `json:"program_digest"`
	ProgramVersion    string          `json:"program_version"`
	State             json.RawMessage `json:"state"`
	StateVersion      uint64          `json:"state_version"`
	Cursor            uint64          `json:"cursor"`
	NextSequence      uint64          `json:"next_sequence"`
	ActiveGeneration  uint64          `json:"active_generation"`
	Status            string          `json:"status"`
	Reason            string          `json:"reason"`
	CellID            string          `json:"cell_id"`
	RoutingGeneration uint64          `json:"routing_generation"`
	Deadline          time.Time       `json:"deadline"`
}
type Activation struct {
	SchedulingVersion int `json:",omitempty"`
	ProgressVersion   int `json:",omitempty"`
	Scope             core.Scope
	AgentID           string
	Generation        uint64
	CellID            string
	RoutingGeneration uint64
	Digest            string
}

func (a Activation) ID() string {
	b, _ := json.Marshal([]string{a.Scope.OrganizationID, a.Scope.ExperimentID, a.AgentID, fmt.Sprint(a.Generation), a.CellID, fmt.Sprint(a.RoutingGeneration)})
	return "agent-" + program.Digest(b)
}
func (a *Activation) Seal() {
	identity := a.ID()
	if a.ProgressVersion != 0 {
		identity += fmt.Sprintf("/progress-v%d", a.ProgressVersion)
	}
	if a.SchedulingVersion != 0 {
		identity += fmt.Sprintf("/scheduling-v%d", a.SchedulingVersion)
	}
	a.Digest = program.Digest([]byte(identity))
}
func (a Activation) Validate() error {
	b := a
	b.Seal()
	if (a.SchedulingVersion != 0 && a.SchedulingVersion != 1) || (a.ProgressVersion != 0 && a.ProgressVersion != 1) || b.Digest != a.Digest || a.Generation == 0 || a.Generation > math.MaxInt64 || a.RoutingGeneration == 0 || a.RoutingGeneration > math.MaxInt64 || !program.SafeID(a.AgentID) || a.CellID == "" {
		return core.ErrInvalid
	}
	return nil
}

type Next struct {
	Pending bool
	Closed  bool
	Input   program.Input
	// Exact JSON bytes cross Temporal as base64, never as RawMessage.
	StateBytes []byte `json:",omitempty"`
	EventBytes []byte `json:",omitempty"`
}

// StepInput keeps the existing top-level activity input fields for prior compact
// histories, with authoritative byte supplements on newly scheduled decisions.
// The two raw JSON fields are nil in new transport payloads to avoid duplication.
type StepInput struct {
	program.Input
	StateBytes []byte `json:",omitempty"`
	EventBytes []byte `json:",omitempty"`
}
type Claim struct {
	Activation Activation
	Owner      string
	Generation uint64
	Until      time.Time
}
type Decision struct {
	ID     string         `json:"decision_id"`
	Cursor uint64         `json:"cursor"`
	Input  program.Input  `json:"input"`
	Output program.Output `json:"output"`
}
type Action struct {
	Sequence   uint64         `json:"sequence"`
	ID         string         `json:"action_id"`
	DecisionID string         `json:"decision_id"`
	Status     string         `json:"status"`
	Reason     string         `json:"reason"`
	Proposal   program.Action `json:"proposal"`
}
type Artifact struct {
	ID        string `json:"artifact_id"`
	AgentID   string `json:"agent_id"`
	ActionID  string `json:"action_id"`
	Digest    string `json:"sha256"`
	Size      int64  `json:"size"`
	MediaType string `json:"media_type"`
	Content   []byte `json:"content"`
}

// ArtifactBackend permits a future immutable object-store implementation. The
// current implementation is a scoped, bounded PostgreSQL-local content store.
type ArtifactBackend interface {
	Artifact(context.Context, core.Scope, string) (Artifact, error)
}
type PublicStore interface {
	RegisterAgent(context.Context, core.Scope, Registration) (Receipt, error)
	AppendEvent(context.Context, core.Scope, string, Submission) (Receipt, error)
	Agent(context.Context, core.Scope, string) (Agent, error)
	Decisions(context.Context, core.Scope, string, uint64, int) ([]Decision, error)
	Actions(context.Context, core.Scope, string, uint64, int) ([]Action, error)
	ArtifactBackend
	Decision(context.Context, core.Scope, string, string) (Decision, error)
	Action(context.Context, core.Scope, string, string) (Action, error)
}

type Retry struct {
	Version            int    `json:"version"`
	OperationID        string `json:"operation_id"`
	IdempotencyKey     string `json:"idempotency_key"`
	ExpectedRevision   uint64 `json:"expected_revision"`
	ExpectedGeneration uint64 `json:"expected_generation"`
}

func (r Retry) Validate() error {
	if r.Version != 1 || !program.SafeID(r.OperationID) || !program.SafeID(r.IdempotencyKey) || r.ExpectedRevision == 0 || r.ExpectedRevision > math.MaxInt64 || r.ExpectedGeneration == 0 || r.ExpectedGeneration >= math.MaxInt64 {
		return core.ErrInvalid
	}
	return nil
}

// AgentSummary is a metadata-only catalog row, never saved state or program data.
type AgentSummary struct {
	ID               string `json:"agent_id"`
	ProgramVersion   string `json:"program_version"`
	Status           string `json:"status"`
	Reason           string `json:"reason"`
	StateVersion     uint64 `json:"state_version"`
	Cursor           uint64 `json:"cursor"`
	ObservedRevision uint64 `json:"observed_policy_revision"`
}
type AgentPage struct {
	Items []AgentSummary `json:"agents"`
	Next  string         `json:"next_cursor"`
}
