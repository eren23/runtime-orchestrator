package runnerprocess

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
)

func workspaceBundle() inputbundle.InputBundle {
	data := []byte("checkpoint\n")
	ref := inputbundle.ArtifactRef{Version: 1, ID: "input-x", SHA256: program.Digest(data), Size: int64(len(data)), MediaType: "text/plain"}
	raw, _ := json.Marshal(inputbundle.InputManifest{Version: 1, Application: "test", ApplicationVersion: "1", Files: []inputbundle.InputFile{{Path: "data/checkpoint.txt", Ref: ref}}})
	return inputbundle.InputBundle{Manifest: raw, Files: []inputbundle.ResolvedInputFile{{Path: "data/checkpoint.txt", Ref: ref, Content: data}}}
}
func TestWorkspaceRejectsSymlinkRoot(t *testing.T) {
	root := t.TempDir()
	target := t.TempDir()
	link := filepath.Join(root, "work")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if err := materializeWorkspace(link, workspaceBundle(), 65532); err == nil {
		t.Fatal("followed symlink work root")
	}
}
func TestWorkspaceFreshProtectedInputs(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires root Linux permission fixture; Mac skip is not isolation evidence")
	}
	work, err := os.MkdirTemp("/tmp", "workspace-v2-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(work)
	b := workspaceBundle()
	if err := materializeWorkspace(work, b, 65532); err != nil {
		t.Fatal(err)
	}
	actual, err := os.ReadFile(filepath.Join(work, "inputs/data/checkpoint.txt"))
	if err != nil || !bytes.Equal(actual, b.Files[0].Content) {
		t.Fatal("input bytes", err)
	}
	for _, name := range []string{".", "inputs", "inputs/data", "inputs/data/checkpoint.txt"} {
		info, err := os.Lstat(filepath.Join(work, name))
		if err != nil || info.Mode().Perm()&0022 != 0 {
			t.Fatal("writable input ancestor", name, info, err)
		}
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// UID 65532 cannot read the build folder of `go test` (mode 0700). The child runs from a copy that it can read.
	probeDir, err := os.MkdirTemp("/tmp", "workspace-probe-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(probeDir)
	binary, err := os.ReadFile(exe)
	if err != nil {
		t.Fatal(err)
	}
	probe := filepath.Join(probeDir, "probe.test")
	if err := os.WriteFile(probe, binary, 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{probeDir, probe} { // the modes do not depend on the umask
		if err := os.Chmod(name, 0755); err != nil {
			t.Fatal(err)
		}
	}
	child := exec.Command(probe, "-test.run=^TestWorkspaceChildProbe$")
	child.Env = []string{"WORKSPACE_CHILD=" + work}
	child.SysProcAttr = &syscall.SysProcAttr{Credential: &syscall.Credential{Uid: 65532, Gid: 65532}}
	if output, err := child.CombinedOutput(); err != nil {
		t.Fatalf("nonroot permission witness: %v %s", err, output)
	}
	if err := os.WriteFile(filepath.Join(work, "output/stale"), []byte("implicit continuity"), 0600); err != nil {
		t.Fatal(err)
	}
	// A link in the output points to a directory outside the workspace. The reset removes the link and not its target.
	outside := t.TempDir()
	kept := filepath.Join(outside, "kept")
	if err := os.WriteFile(kept, []byte("outside"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(outside, 0751); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(outside, 0, 65532); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(work, "output/link")); err != nil {
		t.Fatal(err)
	}
	if err := materializeWorkspace(work, b, 65532); err != nil {
		t.Fatal(err)
	}
	if left, err := os.ReadDir(filepath.Join(work, "output")); err != nil || len(left) != 0 {
		t.Fatal("stale output survived", left, err)
	}
	info, err := os.Stat(outside)
	if err != nil || info.Mode().Perm() != 0751 || info.Sys().(*syscall.Stat_t).Gid != 65532 {
		t.Fatal("the reset changed the target of a link", info, err)
	}
	if data, err := os.ReadFile(kept); err != nil || string(data) != "outside" {
		t.Fatal("the reset changed a file behind a link", err)
	}
}

func TestWorkspaceChildProbe(t *testing.T) {
	work := os.Getenv("WORKSPACE_CHILD")
	if work == "" {
		t.Skip("subprocess probe only")
	}
	input := filepath.Join(work, "inputs/data/checkpoint.txt")
	if _, err := os.ReadFile(input); err != nil {
		t.Fatal("cannot read granted input", err)
	}
	for _, operation := range []func() error{
		func() error { return os.Remove(input) },
		func() error { return os.Chmod(input, 0666) },
		func() error { return os.WriteFile(input, []byte("tamper"), 0666) },
		func() error { return os.Rename(filepath.Join(work, "inputs"), filepath.Join(work, "moved")) },
		func() error { return os.Mkdir(filepath.Join(work, "unauthorized"), 0777) },
	} {
		if operation() == nil {
			t.Fatal("child modified protected input tree")
		}
	}
	if err := os.WriteFile(filepath.Join(work, "output/allowed"), []byte("positive"), 0600); err != nil {
		t.Fatal("output denied", err)
	}
}

func TestInputModesAreIndependentOfOperatorUmask(t *testing.T) {
	previous := syscall.Umask(0077)
	defer syscall.Umask(previous)
	dir := t.TempDir()
	root, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err = writeInputAt(int(root.Fd()), "nested/data", []byte("x")); err != nil {
		t.Fatal(err)
	}
	file, err := os.Stat(filepath.Join(dir, "nested/data"))
	if err != nil || file.Mode().Perm() != 0444 {
		t.Fatal("input mode follows umask", file, err)
	}
	parent, err := os.Stat(filepath.Join(dir, "nested"))
	if err != nil || parent.Mode().Perm() != 0755 {
		t.Fatal("ancestor mode follows umask", parent, err)
	}
}
