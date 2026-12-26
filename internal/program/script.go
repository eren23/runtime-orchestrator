package program

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"mime"
	"strings"
)

// Script is data interpreted by the trusted development driver, never host code.
type Script struct {
	InputManifest []byte          `json:"input_manifest,omitempty"`
	Version       string          `json:"version"`
	OCI           *OCI            `json:"oci,omitempty"`
	MessageSender bool            `json:"message_sender,omitempty"` // asks for Input.MessageSender. The runner in the image must know the field
	CopyEvent     bool            `json:"copy_event"`
	State         json.RawMessage `json:"state,omitempty"`
	Actions       []Instruction   `json:"actions"`
}
type Instruction struct {
	Kind      string          `json:"kind"`
	Recipient string          `json:"recipient,omitempty"`
	FromEvent bool            `json:"from_event,omitempty"`
	Message   json.RawMessage `json:"message,omitempty"`
	Content   []byte          `json:"content,omitempty"`
	MediaType string          `json:"media_type,omitempty"`
}

func SafeID(s string) bool {
	return s != "." && s != ".." && id(s) && !strings.ContainsAny(s, "/\\?#%")
}
func Digest(b []byte) string    { x := sha256.Sum256(b); return hex.EncodeToString(x[:]) }
func (s Script) Digest() string { b, _ := json.Marshal(s); return Digest(b) }
func (s Script) Validate() error {
	b, _ := json.Marshal(s)
	if s.MessageSender && s.Version != "oci-step/v2" {
		return core.ErrInvalid
	}
	if s.Version == "oci-step/v1" || s.Version == "oci-step/v2" {
		if s.Version == "oci-step/v2" {
			if len(s.InputManifest) == 0 || len(s.InputManifest) > MaxBodyV2 {
				return core.ErrInvalid
			}
		} else if s.InputManifest != nil {
			return core.ErrInvalid
		}
		if s.OCI == nil || s.CopyEvent || len(s.State) > 0 || len(s.Actions) > 0 {
			return core.ErrInvalid
		}
		return s.OCI.Validate()
	}
	if s.OCI != nil || s.InputManifest != nil {
		return core.ErrInvalid
	}
	if s.Version != "scripted/v1" || len(b) > 65536 || len(s.Actions) > 32 || (s.CopyEvent && len(s.State) > 0) || (!s.CopyEvent && !validJSON(s.State)) {
		return core.ErrInvalid
	}
	for i, a := range s.Actions {
		switch a.Kind {
		case "message":
			if !SafeID(a.Recipient) || len(a.Content) > 0 || a.MediaType != "" || (a.FromEvent && len(a.Message) > 0) || (!a.FromEvent && !validJSON(a.Message)) {
				return core.ErrInvalid
			}
		case "artifact":
			if a.Recipient != "" || len(a.Message) > 0 || len(a.Content) > 65536 || (a.FromEvent && len(a.Content) > 0) || len(a.MediaType) > 128 {
				return core.ErrInvalid
			}
			if _, _, e := mime.ParseMediaType(a.MediaType); e != nil {
				return core.ErrInvalid
			}
		case "finish":
			if i != len(s.Actions)-1 || a.Recipient != "" || a.FromEvent || len(a.Content) > 0 || len(a.Message) > 0 || a.MediaType != "" {
				return core.ErrInvalid
			}
		default:
			return core.ErrInvalid
		}
	}
	return nil
}

// OCI selects an immutable operator-approved image and profile; no executable arguments.
type OCI struct {
	PoolID          string `json:"pool_id"`
	PoolRevision    string `json:"pool_revision"`
	ProfileRevision string `json:"profile_revision"`
	Image           string `json:"image"`
}

func (o OCI) Validate() error {
	if !SafeID(o.PoolID) || !SafeID(o.PoolRevision) || !SafeID(o.ProfileRevision) || len(o.Image) > 512 {
		return core.ErrInvalid
	}
	parts := strings.Split(o.Image, "@sha256:")
	if len(parts) != 2 || parts[0] == "" || len(parts[1]) != 64 {
		return core.ErrInvalid
	}
	if _, e := hex.DecodeString(parts[1]); e != nil {
		return core.ErrInvalid
	}
	return nil
}
