package execution

import "github.com/eren23/runtime-orchestrator/internal/inputbundle"

// The decision writer uses this type and decoder.
type InputManifest = inputbundle.InputManifest

func DecodeInputManifest(raw []byte) (InputManifest, error) {
	return inputbundle.DecodeInputManifest(raw)
}
