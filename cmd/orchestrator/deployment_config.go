package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

func protectedBytes(path string) ([]byte, error) {
	f, e := os.Open(path)
	if e != nil {
		return nil, core.ErrDenied
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 262144 {
		return nil, core.ErrDenied
	}
	raw, e := io.ReadAll(io.LimitReader(f, 262145))
	if e != nil || len(raw) > 262144 {
		return nil, core.ErrDenied
	}
	return raw, nil
}

// A protected operator record binds delivered bytes. It does not authenticate
// the external build/host: that is the accepting operator's evidence boundary.
func validateDeployment(path string, required ...string) error {
	raw, e := protectedBytes(path)
	if e != nil {
		return e
	}
	var record struct {
		Version              int
		Source, Ops, Binding string
		ExpiresAt            time.Time
		Files                map[string]string
	}
	if json.Unmarshal(raw, &record) != nil || record.Version != 1 || record.Source == "" || record.Ops == "" || record.Binding == "" || !time.Now().Before(record.ExpiresAt) || len(record.Files) == 0 || len(record.Files) > 16 {
		return core.ErrDenied
	}
	for _, file := range required {
		if file == "" {
			continue
		}
		if filepath.Clean(filepath.Dir(file)) != filepath.Clean(filepath.Dir(path)) {
			return core.ErrDenied
		}
		if _, ok := record.Files[filepath.Base(file)]; !ok {
			return core.ErrDenied
		}
	}
	for name, want := range record.Files {
		if filepath.Base(name) != name || name == "." || name == "deployment.json" {
			return core.ErrDenied
		}
		data, e := protectedBytes(filepath.Join(filepath.Dir(path), name))
		if e != nil {
			return e
		}
		sum := sha256.Sum256(data)
		if hex.EncodeToString(sum[:]) != want {
			return core.ErrConflict
		}
	}
	return nil
}

func validateDeploymentDatabase(address string) error {
	u, e := url.Parse(address)
	if e != nil || u.Scheme != "postgres" && u.Scheme != "postgresql" || u.Host == "" || u.Query().Get("sslmode") != "verify-full" || u.Query().Get("sslrootcert") != "/operator/postgres-ca.crt" {
		return core.ErrDenied
	}
	return nil
}

// Bind environment-supplied values to the same immutable delivered bytes whose
// hash validateDeployment checks. TLS alone does not bind the intended host.
func validateDeploymentValue(record, name, value string) error {
	raw, err := protectedBytes(filepath.Join(filepath.Dir(record), name))
	if err != nil || string(raw) != value {
		return core.ErrDenied
	}
	return nil
}
