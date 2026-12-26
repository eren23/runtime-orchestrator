package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestProtectedRunnerConfigRejectsReadableOrMissingDigest(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	raw := []byte(`{"Binding":{"Organization":"o","Run":"r","Agent":"a","Attempt":"attempt","UID":"sandbox"},"Credential":"MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=","Argv":["/app"],"UID":65532,"GID":65532,"InputDigest":"digest"}`)
	os.WriteFile(path, raw, 0600)
	c, e := loadConfiguration(path, "pod")
	if e != nil || c.Binding.PhysicalUID != "pod" {
		t.Fatal(c, e)
	}
	os.Chmod(path, 0640)
	if _, e = loadConfiguration(path, "pod"); e == nil {
		t.Fatal("readable config accepted")
	}
	os.Chmod(path, 0600)
	if _, e = loadConfiguration(path, ""); e == nil {
		t.Fatal("missing physical identity accepted")
	}
}

// Intent: a warm runner learns its mode from its protected configuration. Verdict: Warm loads for a pool runner and is
// refused for a runner that starts with a step binding.
func TestWarmRunnerConfigLoads(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	os.WriteFile(path, []byte(`{"Binding":{"Attempt":"pod","UID":"sandbox"},"Credential":"MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=","Argv":["/app"],"UID":65532,"GID":65532,"InputDigest":"pod","Warm":true}`), 0600)
	if c, e := loadConfiguration(path, "pod"); e != nil || !c.Warm {
		t.Fatal("warm configuration", c, e)
	}
	os.WriteFile(path, []byte(`{"Binding":{"Organization":"o","Run":"r","Agent":"a","Attempt":"attempt","UID":"sandbox"},"Credential":"MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE=","Argv":["/app"],"UID":65532,"GID":65532,"InputDigest":"digest","Warm":true}`), 0600)
	if _, e := loadConfiguration(path, "pod"); e == nil {
		t.Fatal("a bound runner accepted Warm")
	}
}
