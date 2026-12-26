package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDeploymentConfigRejectsDivergenceBeforeStartup(t *testing.T) {
	dir := t.TempDir()
	raw := []byte("accepted activation bytes")
	sum := sha256.Sum256(raw)
	os.WriteFile(filepath.Join(dir, "recovery.json"), raw, 0600)
	record := map[string]any{"Version": 1, "Source": "reviewed-source", "Ops": "reviewed-ops", "Binding": "accepted-build", "ExpiresAt": time.Now().Add(time.Hour), "Files": map[string]string{"recovery.json": hex.EncodeToString(sum[:])}}
	data, _ := json.Marshal(record)
	path := filepath.Join(dir, "deployment.json")
	os.WriteFile(path, data, 0600)
	if e := validateDeployment(path); e != nil {
		t.Fatal(e)
	}
	if e := validateDeployment(path, filepath.Join(dir, "runtime.json")); e == nil {
		t.Fatal("unbound configured file accepted")
	}
	os.WriteFile(filepath.Join(dir, "recovery.json"), []byte("different epoch"), 0600)
	if e := validateDeployment(path); e == nil {
		t.Fatal("configuration divergence accepted")
	}
}

func TestAcceptedDeploymentRequiresVerifiedDatabaseTLS(t *testing.T) {
	for _, address := range []string{"postgres://user:password@db/product?sslmode=disable", "postgres://user:password@db/product?sslmode=require", "postgres://user:password@db/product?sslmode=verify-full&sslrootcert=/tmp/unbound"} {
		if validateDeploymentDatabase(address) == nil {
			t.Fatal("unverified database transport accepted")
		}
	}
	if e := validateDeploymentDatabase("postgres://user:password@db/product?sslmode=verify-full&sslrootcert=/operator/postgres-ca.crt"); e != nil {
		t.Fatal(e)
	}
}

func TestDatabaseEnvironmentMustMatchAcceptedDeliveredBytes(t *testing.T) {
	dir := t.TempDir()
	accepted := "postgres://app:secret@accepted/product?sslmode=verify-full&sslrootcert=/operator/postgres-ca.crt"
	if err := os.WriteFile(filepath.Join(dir, "database-url"), []byte(accepted), 0600); err != nil {
		t.Fatal(err)
	}
	record := filepath.Join(dir, "deployment.json")
	if err := validateDeploymentValue(record, "database-url", accepted); err != nil {
		t.Fatal(err)
	}
	if err := validateDeploymentValue(record, "database-url", "postgres://app:secret@other/product?sslmode=verify-full&sslrootcert=/operator/postgres-ca.crt"); err == nil {
		t.Fatal("environment substituted a different protected database")
	}
}
