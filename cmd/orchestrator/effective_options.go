package main

import (
	"bytes"
	"encoding/json"
	"io"
	"path/filepath"
	"reflect"

	"github.com/eren23/runtime-orchestrator/internal/core"
)

// These are effective parsed options, not raw argv. The database secret remains
// separately bound to delivered database-url bytes. All file references and
// nonsecret security/routing/budget selections participate, even at zero values.
func effectiveDeploymentOptions(c config) map[string]any {
	databaseFile := ""
	if c.role != "workflow-worker" && c.role != "prepare-config" {
		databaseFile = filepath.Join(filepath.Dir(c.deploymentConfig), "database-url")
	}
	result := map[string]any{
		"version": 1, "role": c.role, "temporal_address": c.temporal, "temporal_namespace": c.namespace, "cell": c.cell, "routing_generation": c.generation,
		"oidc_issuer": c.issuer, "oidc_audience": c.audience, "development_auth": c.dev, "listen": c.listen, "api": c.api,
		"timeout_ns": int64(c.timeout), "max_logical_agents": c.maxAgents, "capacity_budget": c.budget,
		"files": map[string]string{"deployment": c.deploymentConfig, "temporal": c.temporalConfig, "recovery": c.recoveryConfig, "runtime": c.runtimeConfig, "artifacts": c.artifactConfig, "tls_cert": c.tlsCert, "tls_key": c.tlsKey, "subjects": c.subjects, "database": databaseFile},
	}
	return result
}

func validateEffectiveOptions(c config) error {
	path := filepath.Join(filepath.Dir(c.deploymentConfig), "effective-options.json")
	if err := validateDeployment(c.deploymentConfig, path); err != nil {
		return err
	}
	accepted, err := protectedBytes(path)
	if err != nil {
		return err
	}
	actual, err := json.Marshal(effectiveDeploymentOptions(c))
	if err != nil {
		return core.ErrInvalid
	}
	// UseNumber preserves exact routing generations; map equality also requires
	// every generated key, correct value type, no null/missing/extra option slots.
	decode := func(raw []byte) (any, error) {
		d := json.NewDecoder(bytes.NewReader(raw))
		d.UseNumber()
		var value any
		if err := d.Decode(&value); err != nil {
			return nil, err
		}
		if err := d.Decode(new(any)); err != io.EOF {
			return nil, core.ErrInvalid
		}
		return value, nil
	}
	want, err := decode(accepted)
	if err != nil {
		return core.ErrInvalid
	}
	got, err := decode(actual)
	if err != nil {
		return core.ErrInvalid
	}
	if !reflect.DeepEqual(want, got) {
		return core.ErrConflict
	}
	return nil
}
