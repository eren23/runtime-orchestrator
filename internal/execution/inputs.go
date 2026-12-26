package execution

import (
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"math"
)

const InputPrefix = "input-"

type ArtifactRef = inputbundle.ArtifactRef

type InputIngest struct {
	Version          int    `json:"version"`
	OperationID      string `json:"operation_id"`
	IdempotencyKey   string `json:"idempotency_key"`
	ExpectedRevision uint64 `json:"expected_revision"`
	MediaType        string `json:"media_type"`
	Size             int64  `json:"size"`
	SHA256           string `json:"sha256"`
	Content          []byte `json:"content"`
}

func (q InputIngest) Validate() error {
	r := ArtifactRef{Version: 1, ID: "validation", SHA256: q.SHA256, Size: q.Size, MediaType: q.MediaType}
	if q.Version != 1 || !program.SafeID(q.OperationID) || !program.SafeID(q.IdempotencyKey) || q.ExpectedRevision == 0 || q.ExpectedRevision > math.MaxInt64 || inputbundle.ValidateInputContent(r, q.Content) != nil {
		return core.ErrInvalid
	}
	return nil
}

type InputAcceptance struct {
	Version     int         `json:"version"`
	OperationID string      `json:"operation_id"`
	State       string      `json:"state"`
	Publication string      `json:"publication"`
	Ref         ArtifactRef `json:"ref"`
}

// Receipt never changes; Publication reports current visibility separately.
type InputStatus struct {
	Receipt     InputAcceptance `json:"receipt"`
	Publication string          `json:"publication"`
	Ref         ArtifactRef     `json:"ref"`
}

// ReadGrant records an explicit operator allow/revoke for one exact identity.
type ReadGrant struct {
	Version          int         `json:"version"`
	OperationID      string      `json:"operation_id"`
	IdempotencyKey   string      `json:"idempotency_key"`
	ExpectedRevision uint64      `json:"expected_revision"`
	AgentID          string      `json:"agent_id"`
	Ref              ArtifactRef `json:"ref"`
	Allow            bool        `json:"allow"`
}

func (q ReadGrant) Validate() error {
	if q.Version != 1 || !program.SafeID(q.OperationID) || !program.SafeID(q.IdempotencyKey) || !program.SafeID(q.AgentID) || q.ExpectedRevision == 0 || q.ExpectedRevision > math.MaxInt64 || q.Ref.Validate() != nil {
		return core.ErrInvalid
	}
	return nil
}

type GrantAcceptance struct {
	Version     int    `json:"version"`
	OperationID string `json:"operation_id"`
	State       string `json:"state"`
	Sequence    int64  `json:"sequence"`
}
