package inputbundle

import (
	"encoding/hex"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"mime"
	"strings"
)

const MaxInputBytes = 65536

// ArtifactRef is a complete immutable content identity, independent of storage.
type ArtifactRef struct {
	Version   int    `json:"version"`
	ID        string `json:"artifact_id"`
	SHA256    string `json:"sha256"`
	Size      int64  `json:"size"`
	MediaType string `json:"media_type"`
}

func (r ArtifactRef) Validate() error {
	h, e := hex.DecodeString(r.SHA256)
	media, params, me := mime.ParseMediaType(r.MediaType)
	if r.Version != 1 || !program.SafeID(r.ID) || len(h) != 32 || e != nil || strings.ToLower(r.SHA256) != r.SHA256 || r.Size < 0 || r.Size > MaxInputBytes || me != nil || len(params) != 0 || media != r.MediaType || len(media) > 128 {
		return core.ErrInvalid
	}
	return nil
}
