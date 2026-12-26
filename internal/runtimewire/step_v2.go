package runtimewire

import "github.com/eren23/runtime-orchestrator/internal/program"

// StepVersion is deliberately independent of durable progression version.
// Input and Bundle are exact byte supplements, including the raw manifest.
type StepEnvelopeV2 struct {
	StepVersion int
	Input       []byte
	Bundle      []byte
}

const (
	// Two manifests (initial program and current selection), state and event,
	// base64 encoded, plus bounded input identity/program/receipt metadata.
	MaxInputV2 = 2*((program.MaxBodyV2+2)/3*4) + (program.MaxStateV2+2)/3*4 + (program.MaxEventV2+2)/3*4 + 32768
	// Manifest+file bytes total64KiB. Sixteen full refs/path entries bounded
	// separately; extra3 bytes per independently base64-encoded file.
	MaxBundleV2        = (program.MaxBodyV2+2)/3*4 + 16*(3+240+128*6+64+128*6+256) + 1024
	MaxStepV2          = (MaxInputV2+2)/3*4 + (MaxBundleV2+2)/3*4 + 128
	MaxEnvelopeV2      = (MaxStepV2+2)/3*4 + (program.MaxOutputV2+2)/3*4 + 32768
	MaxJournalInputV2  = MaxInputV2 + 1024
	MaxJournalOutputV2 = program.MaxOutputV2 + 1024
)

func EnvelopeLimit(step int) int {
	if step == 2 {
		return MaxEnvelopeV2
	}
	return MaxEnvelope
}
func OutputLimit(step int) int {
	if step == 2 {
		return program.MaxOutputV2
	}
	return 131072
}
func InputLimit(step int) int {
	if step == 2 {
		return MaxStepV2
	}
	return 262144
}

// Registration includes one base64 manifest, raw state and worst-case escaped
// public identities/OCI config. Whitespace remains bounded by the same ceiling.
const MaxRegistrationV2 = (program.MaxBodyV2+2)/3*4 + program.MaxStateV2 + 6*(6*128+512) + 4096
