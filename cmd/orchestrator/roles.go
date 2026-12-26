package main

import (
	"bytes"
	"context"
	"errors"
	"github.com/eren23/runtime-orchestrator/internal/workers"
	"go.temporal.io/sdk/client"
	"io"
	"os"
	"path/filepath"
)

// Workflow-only role has no database/provider/gateway configuration or credentials.
func workflowWorker(ctx context.Context, c config) error {
	setup, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	options, e := temporalOptions(c)
	if e != nil {
		return e
	}
	tc, e := client.DialContext(setup, options)
	if e != nil {
		return errors.New("Temporal unavailable")
	}
	defer tc.Close()
	w, e := workers.New(tc, c.cell, c.role, 0, nil, nil, nil)
	if e != nil {
		return e
	}
	if e = w.Start(); e != nil {
		return errors.New("workflow worker unavailable")
	}
	defer w.Stop()
	<-ctx.Done()
	return nil
}

// Fixed-path trusted init copies projected root-only Secrets for nonroot control
// processes. No shell, network, source execution or arbitrary destination paths.
func prepareOperatorFiles() error {
	if os.Geteuid() != 0 {
		return errors.New("trusted init requires root")
	}
	entries, e := os.ReadDir("/bootstrap")
	if e != nil || len(entries) > 32 {
		return errors.New("invalid bootstrap")
	}
	if e = os.MkdirAll("/operator", 0700); e != nil {
		return e
	}
	st, e := os.Lstat("/operator")
	if e != nil || !st.IsDir() || st.Mode()&os.ModeSymlink != 0 {
		return errors.New("unsafe delivery directory")
	}
	// Only this trusted init writes this volume; the application mounts it read-only.
	// CHOWN permits an exact retry without DAC_OVERRIDE after a prior successful init.
	if e = os.Chown("/operator", 0, 0); e != nil {
		return e
	}
	if e = os.Chmod("/operator", 0700); e != nil {
		return e
	}
	for _, entry := range entries {
		if entry.Name()[0] == '.' {
			continue
		}
		in, e := os.Open(filepath.Join("/bootstrap", entry.Name()))
		if e != nil {
			return e
		}
		info, e := in.Stat()
		if e != nil || !info.Mode().IsRegular() || info.Size() > 262144 || info.Mode().Perm()&0077 != 0 {
			in.Close()
			return errors.New("unsafe bootstrap input")
		}
		raw, e := io.ReadAll(io.LimitReader(in, 262145))
		in.Close()
		if e != nil || len(raw) > 262144 {
			return errors.New("bootstrap input bound")
		}
		destination := filepath.Join("/operator", entry.Name())
		if prior, e := os.Lstat(destination); e == nil {
			if !prior.Mode().IsRegular() || prior.Mode().Perm()&0077 != 0 || prior.Size() > 262144 {
				return errors.New("unsafe existing delivery")
			}
			if e = os.Chown(destination, 0, 0); e != nil {
				return e
			}
			old, e := os.ReadFile(destination)
			if e != nil || !bytes.Equal(old, raw) {
				return errors.New("immutable delivery mismatch; fresh Pod required")
			}
			if e = os.Chown(destination, 65532, 65532); e != nil {
				return e
			}
			continue
		} else if !os.IsNotExist(e) {
			return e
		}
		temporary := filepath.Join("/operator", ".prepare-"+entry.Name())
		if prior, e := os.Lstat(temporary); e == nil {
			if !prior.Mode().IsRegular() || prior.Mode().Perm()&0077 != 0 || prior.Size() > 262144 {
				return errors.New("unsafe interrupted delivery")
			}
			if e = os.Remove(temporary); e != nil {
				return e
			}
		} else if !os.IsNotExist(e) {
			return e
		}
		out, e := os.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if e != nil {
			return e
		}
		_, e = out.Write(raw)
		if e == nil {
			e = out.Sync()
		}
		if e == nil {
			e = out.Chown(65532, 65532)
		}
		closeError := out.Close()
		if e != nil {
			return e
		}
		if closeError != nil {
			return closeError
		}
		if e = os.Rename(temporary, destination); e != nil {
			return e
		}
	}

	return os.Chown("/operator", 65532, 65532)
}
