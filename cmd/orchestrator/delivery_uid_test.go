package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
)

// Root owns the cached Linux fixture lifecycle. This test runs only in an
// explicitly selected disposable container with /bootstrap and /operator tmpfs.
func TestOperatorDeliveryChosenUID(t *testing.T) {
	if os.Getenv("ORCHESTRATOR_UID_CHILD") == "1" {
		if os.Geteuid() != 65532 {
			t.Fatal("wrong application UID")
		}
		value, e := loadRecovery("/operator/recovery.json")
		if e != nil || value.Activation.Deployment != "uid-fixture" {
			t.Fatal("actual loader cannot read delivered activation", e)
		}
		if _, e = loadRecovery("/bootstrap/recovery.json"); e == nil {
			t.Fatal("application read root-only source")
		}
		return
	}
	if runtime.GOOS != "linux" || os.Geteuid() != 0 || os.Getenv("ORCHESTRATOR_UID_FIXTURE") != "1" {
		t.Skip("requires root-owned cached Linux UID fixture; no local claim")
	}
	if _, e := os.Stat("/bootstrap"); e != nil {
		t.Fatal("root must provide /bootstrap tmpfs")
	}
	if _, e := os.Stat("/operator"); e != nil {
		t.Fatal("root must provide /operator tmpfs")
	}
	if e := os.Mkdir("/bootstrap/..v1", 0700); e != nil {
		t.Fatal(e)
	}
	raw := []byte(`{"activation":{"deployment":"uid-fixture","epoch":1,"namespace":""},"expected_epoch":1,"mode":"new","actor":"fixture","reason":"delivery"}`)
	if e := os.WriteFile("/bootstrap/..v1/recovery.json", raw, 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.Symlink("..v1", "/bootstrap/..data"); e != nil {
		t.Fatal(e)
	}
	if e := os.Symlink("..data/recovery.json", "/bootstrap/recovery.json"); e != nil {
		t.Fatal(e)
	}
	// Simulate an init stopped after one complete publication and directory
	// ownership change. The independent input remains unchanged.
	if e := os.WriteFile("/operator/recovery.json", raw, 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.Chown("/operator/recovery.json", 65532, 65532); e != nil {
		t.Fatal(e)
	}
	if e := os.Chmod("/operator", 0700); e != nil {
		t.Fatal(e)
	}
	if e := os.Chown("/operator", 65532, 65532); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile("/bootstrap/..v1/second.json", []byte(`{"accepted":true}`), 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.Symlink("..data/second.json", "/bootstrap/second.json"); e != nil {
		t.Fatal(e)
	}
	if e := prepareOperatorFiles(); e != nil {
		t.Fatal(e)
	}
	if e := prepareOperatorFiles(); e != nil {
		t.Fatal("complete delivery restart", e)
	}
	exe, e := os.Executable()
	if e != nil {
		t.Fatal(e)
	}
	command := exec.Command(filepath.Clean(exe), "-test.run=^TestOperatorDeliveryChosenUID$", "-test.v")
	command.Env = append(os.Environ(), "ORCHESTRATOR_UID_CHILD=1")
	command.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65532, Gid: 65532}}
	if output, e := command.CombinedOutput(); e != nil {
		t.Fatalf("UID loader: %v %s", e, output)
	}
}
