package postgres

import (
	"bytes"
	"context"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/jackc/pgx/v5"
)

// ResolveInputManifest must receive the worker's persisted decision input.
// It preserves the raw manifest exactly; retries must persist/reuse the bundle.
func (s *Store) ResolveInputManifest(ctx context.Context, in program.Input, raw []byte) (inputbundle.InputBundle, error) {
	var out inputbundle.InputBundle
	m, e := inputbundle.DecodeInputManifest(raw)
	if e != nil {
		return out, e
	}
	if e = s.RecheckInputManifest(ctx, in, raw); e != nil {
		return out, e
	}
	out.Manifest = bytes.Clone(raw)
	out.Files = make([]inputbundle.ResolvedInputFile, 0, len(m.Files))
	for _, f := range m.Files {
		a, e := s.ResolveArtifactForInput(ctx, in, f.Ref)
		if e != nil {
			return inputbundle.InputBundle{}, e
		}
		if inputbundle.ValidateInputContent(f.Ref, a.Content) != nil {
			return inputbundle.InputBundle{}, core.ErrDenied
		}
		out.Files = append(out.Files, inputbundle.ResolvedInputFile{Path: f.Path, Ref: f.Ref, Content: a.Content})
	}
	if e = s.RecheckInputManifest(ctx, in, raw); e != nil {
		return inputbundle.InputBundle{}, e
	}
	return out, nil
}

// RecheckInputManifest checks current grants/status after hydration. The
// dispatch transaction can call inputManifestAuthority under its authority lock.
func (s *Store) RecheckInputManifest(ctx context.Context, in program.Input, raw []byte) error {
	m, e := inputbundle.DecodeInputManifest(raw)
	if e != nil {
		return e
	}
	e = s.shared(ctx, in.Scope, func(tx pgx.Tx, x core.Experiment) error { return inputManifestAuthority(ctx, tx, x, in, m) })
	if e != nil {
		return core.ErrDenied
	}
	return nil
}
func inputManifestAuthority(ctx context.Context, tx pgx.Tx, x core.Experiment, in program.Input, m inputbundle.InputManifest) error {
	if e := runtimeAuthority(ctx, tx, x, in); e != nil {
		return core.ErrDenied
	}
	if _, e := storedInputActivation(ctx, tx, in); e != nil {
		return core.ErrDenied
	}
	for _, f := range m.Files {
		if e := inputReadAuthority(ctx, tx, x, in, f.Ref); e != nil {
			return e
		}
	}
	return nil
}
