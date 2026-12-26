package program

import (
	"encoding/hex"
	"mime"
)

const (
	MaxStateV2 = 32 << 10
	MaxEventV2 = 8 << 10
	MaxBodyV2  = 64 << 10
	// Each action has at most four bounded128-byte strings, pessimistically
	// JSON-escaped at6 bytes per byte, plus1024 bytes of fixed fields/numbers.
	V2ActionMetadata = 32 * (4*128*6 + 1024)
	MaxOutputV2      = ((MaxStateV2 + 2) / 3 * 4) + 2*((MaxBodyV2+2)/3*4) + V2ActionMetadata + 4096
)

func IsOCI(version string) bool { return version == "oci-step/v1" || version == "oci-step/v2" }

// Only these bodies can pass the version and shape checks at the wire boundary.
type actionBody interface{ bodyBytes() int }
type messageBody []byte
type artifactBody []byte
type finishBody struct{}
type gatewayBody Gateway

func (m messageBody) bodyBytes() int  { return len(m) }
func (a artifactBody) bodyBytes() int { return len(a) }
func (finishBody) bodyBytes() int     { return 0 }
func (g gatewayBody) bodyBytes() int  { return len(g.Arguments) }

func (a Action) variant(v2 bool) actionBody {
	if a.Kind != "gateway" && a.Gateway != nil {
		return nil
	}
	switch a.Kind {
	case "gateway":
		return a.gatewayBody()
	case "message":
		return a.messageBody(v2)
	case "finish":
		return a.finishBody(v2)
	case "artifact":
		return a.artifactBody(v2)
	}
	return nil
}

func (a Action) finishBody(v2 bool) actionBody {
	if a.Recipient == "" && len(a.Message) == 0 && a.Artifact == nil && len(a.Content) == 0 && (!v2 || a.MediaType == "") {
		return finishBody{}
	}
	return nil
}

func (a Action) gatewayBody() actionBody {
	if a.Gateway == nil || a.Gateway.Validate() != nil || !SafeID(a.Recipient) || a.Artifact != nil || len(a.Message) > 0 || len(a.Content) > 0 || a.MediaType != "" {
		return nil
	}
	return gatewayBody(*a.Gateway)
}

func (a Action) messageBody(v2 bool) actionBody {
	if v2 && (len(a.Message) > MaxEventV2 || len(a.Content) != 0 || a.MediaType != "") {
		return nil
	}
	if !id(a.Recipient) || !validJSON(a.Message) || a.Artifact != nil {
		return nil
	}
	return messageBody(a.Message)
}

func (a Action) validArtifactV2() bool {
	if len(a.MediaType) > 128 || a.Recipient != "" || len(a.Message) != 0 || len(a.Content) > MaxBodyV2 {
		return false
	}
	media, params, err := mime.ParseMediaType(a.MediaType)
	return err == nil && len(params) == 0 && media == a.MediaType && a.Artifact.Size == int64(len(a.Content)) && a.Artifact.Digest == Digest(a.Content)
}

func (a Action) artifactBody(v2 bool) actionBody {
	f := a.Artifact
	if f == nil || !id(f.ID) || len(f.Digest) != 64 || f.Size < 0 || f.Size > 1<<30 {
		return nil
	}
	if v2 {
		if !a.validArtifactV2() {
			return nil
		}
	} else if _, err := hex.DecodeString(f.Digest); err != nil {
		return nil
	}
	return artifactBody(a.Content)
}

// ActionBodyBytes is the v2 policy unit; encoded transport is bounded separately.
func (o Output) ActionBodyBytes() int {
	total := 0
	for _, a := range o.Actions {
		total += len(a.Content) + len(a.Message)
		if a.Gateway != nil {
			total += len(a.Gateway.Arguments)
		}
	}
	return total
}
