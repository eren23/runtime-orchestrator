package execution

import (
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"strings"
)

const PublicationEventPrefix = "publication-"

type PublicationReceipt struct {
	Version       int         `json:"version"`
	EventID       string      `json:"event_id"`
	ProducerAgent string      `json:"producer_agent"`
	DecisionID    string      `json:"decision_id"`
	ActionID      string      `json:"action_id"`
	ActionIndex   int         `json:"action_index"`
	Ref           ArtifactRef `json:"ref"`
}

func (r PublicationReceipt) Validate() error {
	if r.Version != 1 || !program.SafeID(r.EventID) || !strings.HasPrefix(r.EventID, PublicationEventPrefix) || !program.SafeID(r.ProducerAgent) || !program.SafeID(r.DecisionID) || r.ActionIndex < 0 || r.ActionIndex >= 32 || r.ActionID != program.ActionID(r.DecisionID, r.ActionIndex) || r.Ref.ID != r.ActionID || r.Ref.Validate() != nil {
		return core.ErrInvalid
	}
	return nil
}
