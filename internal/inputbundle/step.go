package inputbundle

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
)

func StepBytesV2(in program.Input, bundle InputBundle) ([]byte, error) {
	if in.Version != 2 || in.Validate() != nil || bundle.Validate() != nil || !bytes.Equal(in.InputManifest, bundle.Manifest) {
		return nil, core.ErrInvalid
	}
	ib := runtimewire.InputBytes(in)
	bb, err := json.Marshal(bundle)
	if err != nil || len(ib) > runtimewire.MaxInputV2 || len(bb) > runtimewire.MaxBundleV2 {
		return nil, core.ErrInvalid
	}
	raw, err := json.Marshal(runtimewire.StepEnvelopeV2{StepVersion: 2, Input: ib, Bundle: bb})
	if err != nil || len(raw) > runtimewire.MaxStepV2 {
		return nil, core.ErrInvalid
	}
	return raw, nil
}
func DecodeStepV2(raw []byte) (program.Input, InputBundle, error) {
	var envelope runtimewire.StepEnvelopeV2
	var in program.Input
	var bundle InputBundle
	if len(raw) > runtimewire.MaxStepV2 || json.Unmarshal(raw, &envelope) != nil || envelope.StepVersion != 2 {
		return in, bundle, core.ErrInvalid
	}
	var err error
	in, err = runtimewire.DecodeInput(envelope.Input)
	if err != nil || json.Unmarshal(envelope.Bundle, &bundle) != nil {
		return in, bundle, core.ErrInvalid
	}
	expected, err := StepBytesV2(in, bundle)
	if err != nil || !bytes.Equal(expected, raw) {
		return in, bundle, core.ErrInvalid
	}
	return in, bundle, nil
}
