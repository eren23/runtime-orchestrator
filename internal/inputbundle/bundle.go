package inputbundle

import "github.com/eren23/runtime-orchestrator/internal/core"

// Validate binds every materialized byte to its exact ordered manifest entry.
// The manifest decoder accounts for repeated paths' content before allocation.
func (b InputBundle) Validate() error {
	m, err := DecodeInputManifest(b.Manifest)
	if err != nil || len(m.Files) != len(b.Files) {
		return core.ErrInvalid
	}
	for i, f := range b.Files {
		if f.Path != m.Files[i].Path || f.Ref != m.Files[i].Ref || ValidateInputContent(f.Ref, f.Content) != nil {
			return core.ErrInvalid
		}
	}
	return nil
}
