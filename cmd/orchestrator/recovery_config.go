package main

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/postgres"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"io"
	"os"
)

// Existing protected operator-file mechanism; no new PKI or authority service.
func loadRecovery(path string) (v recovery.Install, e error) {
	f, e := os.Open(path)
	if e != nil {
		return v, core.ErrDenied
	}
	defer f.Close()
	stat, e := f.Stat()
	if e != nil || !stat.Mode().IsRegular() || stat.Mode().Perm()&0077 != 0 || stat.Size() > 262144 {
		return v, core.ErrDenied
	}
	d := json.NewDecoder(io.LimitReader(f, 262145))
	d.DisallowUnknownFields()
	if d.Decode(&v) != nil || d.Decode(new(any)) != io.EOF {
		return v, core.ErrInvalid
	}
	return v, nil
}
func configureRecovery(ctx context.Context, s *postgres.Store, path string) error {
	if e := s.CheckSlimSchema(ctx); e != nil {
		return e
	}
	v, e := loadRecovery(path)
	if e != nil {
		return e
	}
	return s.ConfigureRecovery(ctx, v.Activation)
}
