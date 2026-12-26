// runner is a separate sandbox-side binary. Never run it as an API/worker fallback.
package main

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"github.com/eren23/runtime-orchestrator/internal/runner"
	"github.com/eren23/runtime-orchestrator/internal/runnerprocess"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

type configuration struct {
	StepVersion int `json:",omitempty"`
	Binding     runtimewire.Binding
	Credential  []byte
	Argv        []string
	UID, GID    uint32
	InputDigest string
	Warm        bool `json:",omitempty"`
}

func run() error {
	config := flag.String("config", "/control/config.json", "operator-owned mode0600 configuration")
	listen := flag.String("listen", ":8080", "private provider-routed runner listener")
	prepare := flag.Bool("prepare-work", false, "trusted init: prepare child work volume")
	stepVersion := flag.Int("step-version", 0, "explicit workspace profile (0 legacy,2 protected)")
	flag.Parse()
	if *prepare {
		if os.Geteuid() != 0 || flag.NArg() != 0 {
			return errors.New("invalid init")
		}
		if *stepVersion != 0 && *stepVersion != 2 {
			return errors.New("invalid step version")
		}
		if *stepVersion == 2 {
			if e := os.Chown("/work", 0, 0); e != nil {
				return e
			}
			return os.Chmod("/work", 0755)
		}
		if e := os.Chown("/work", 0, 65532); e != nil {
			return e
		}
		return os.Chmod("/work", 0770)
	}
	if flag.NArg() != 0 || os.Geteuid() != 0 || filepath.Dir(*config) != "/control" {
		return errors.New("runner requires private sandbox control directory and privileged credential switching")
	}
	c, e := loadConfiguration(*config, os.Getenv("RUNNER_POD_UID"))
	if e != nil {
		return e
	}
	launch, e := runnerprocess.New(runnerprocess.Config{StepVersion: c.StepVersion, Argv: c.Argv, UID: c.UID, GID: c.GID, WorkDir: "/work"})
	if e != nil {
		return e
	}
	if e = os.MkdirAll("/control/state", 0700); e != nil {
		return e
	}
	if e = os.Chmod("/control", 0700); e != nil {
		return e
	}
	service, e := runner.New("/control/state", c.Binding, c.Credential, launch, 4<<20)
	if e != nil {
		return e
	}
	service.BindDiscovery(c.InputDigest)
	if c.Warm {
		service.KeepWarm(runnerprocess.EndLeftovers)
	}
	// Provider reads this control-owned descriptor; it is never passed to the child.
	identity, e := json.Marshal(service.Identity())
	if e != nil {
		return e
	}
	if e = os.WriteFile("/control/identity.json", identity, 0600); e != nil {
		return e
	}
	server := http.Server{Addr: *listen, Handler: service, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 310 * time.Second, IdleTimeout: 10 * time.Second, MaxHeaderBytes: 8192}
	server.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	return server.ListenAndServeTLS("/control/tls.crt", "/control/tls.key")
}
func main() {
	if e := run(); e != nil {
		os.Stderr.WriteString("runner startup/serving failed\n")
		os.Exit(1)
	}
}

func loadConfiguration(path, podUID string) (configuration, error) {
	var c configuration
	info, e := os.Stat(path)
	if e != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 65536 || podUID == "" {
		return c, errors.New("unsafe runner configuration")
	}
	f, e := os.Open(path)
	if e != nil {
		return c, e
	}
	defer f.Close()
	d := json.NewDecoder(io.LimitReader(f, 65537))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || (c.StepVersion != 0 && c.StepVersion != 2) || d.Decode(new(any)) != io.EOF || c.InputDigest == "" || len(c.Credential) < 32 || c.Binding.Incarnation != "" || c.Binding.BootID != "" || (c.Binding.PhysicalUID != "" && c.Binding.PhysicalUID != podUID) || (c.Warm && c.Binding.Organization != "") {
		return c, errors.New("invalid runner configuration")
	}
	c.Binding.PhysicalUID = podUID
	return c, nil
}
