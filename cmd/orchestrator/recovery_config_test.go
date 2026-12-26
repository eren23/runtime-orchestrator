package main

import (
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/recovery"
	"os"
	"path/filepath"
	"testing"
)

func TestRecoveryStartupProtectedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "activation.json")
	want := recovery.Install{Activation: recovery.Activation{Deployment: "deployment-a", Epoch: 1}, Mode: "new", ExpectedEpoch: 1, Actor: "deployment-operator", Reason: "trusted new installation"}
	b, _ := json.Marshal(want)
	if e := os.WriteFile(path, b, 0600); e != nil {
		t.Fatal(e)
	}
	got, e := loadRecovery(path)
	if e != nil || got.Activation.Deployment != want.Activation.Deployment {
		t.Fatalf("protected positive control: %+v %v", got, e)
	}
	if e = os.Chmod(path, 0644); e != nil {
		t.Fatal(e)
	}
	if _, e = loadRecovery(path); e == nil {
		t.Fatal("world-readable activation accepted")
	}
	if e = os.Chmod(path, 0600); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(path, append(b, []byte(` {}`)...), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e = loadRecovery(path); e == nil {
		t.Fatal("trailing activation accepted")
	}
	_ = context.Background()
}
