package runnerprocess

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"github.com/eren23/runtime-orchestrator/internal/runtimewire"
	"io"
	"os"
	"syscall"
	"testing"
	"time"
)

func TestV2LauncherEndToEnd(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("requires isolated Linux root fixture with16MiB /work tmpfs")
	}
	info, err := os.Stat("/work")
	if err != nil || !info.IsDir() {
		t.Skip("requires /work fixture mount")
	}
	previous := syscall.Umask(0077)
	defer syscall.Umask(previous)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	launch, err := New(Config{StepVersion: 2, Argv: []string{exe, "-test.run=^TestV2LauncherChild$"}, UID: 65532, GID: 65532, WorkDir: "/work"})
	if err != nil {
		t.Fatal(err)
	}
	bundle := workspaceBundle()
	in := program.Input{Version: 2, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "a", ActivationID: "act", DecisionID: "d", ProgramDigest: program.Digest(nil), ProgramVersion: "oci-step/v2", ActivationGeneration: 1, PolicyRevision: 1, RoutingGeneration: 1, CellID: "c", Event: program.Event{ID: "e", Kind: "event", Data: []byte(" {\"n\":9007199254740993,\"u\":\"π\"}\n")}, State: []byte(`{}`), InputManifest: bundle.Manifest}
	raw, err := inputbundle.StepBytesV2(in, bundle)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("ORCHESTRATOR_TOKEN", "must-not-reach-child")
	for run := 0; run < 2; run++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		result, err := launch.Run(ctx, raw, program.MaxOutputV2)
		cancel()
		if err != nil {
			t.Fatal("real child", run, err)
		}
		output, err := runtimewire.DecodeOutput(result)
		if err != nil || !bytes.Equal(output.State, in.Event.Data) || len(output.Actions) != 1 || len(output.Actions[0].Content) != 65536 {
			t.Fatal("exact child result", err)
		}
	}
}
func TestV2LauncherChild(t *testing.T) {
	if os.Getenv("HOME") != "/work/output" {
		t.Skip("launcher subprocess only")
	}
	fail := func() { os.Exit(21) }
	if os.Geteuid() == 0 || os.Getenv("ORCHESTRATOR_TOKEN") != "" {
		fail()
	}
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, runtimewire.MaxInputV2+1))
	if err != nil {
		fail()
	}
	var envelope map[string]json.RawMessage
	if json.Unmarshal(raw, &envelope) != nil || len(envelope) != 3 || envelope["Bundle"] != nil {
		fail()
	}
	in, err := runtimewire.DecodeInput(raw)
	if err != nil {
		fail()
	}
	if left, err := os.ReadDir("."); err != nil || len(left) != 0 {
		fail()
	}
	data, err := os.ReadFile("/work/inputs/data/checkpoint.txt")
	if err != nil || string(data) != "checkpoint\n" {
		fail()
	}
	if os.Remove("/work/inputs/data/checkpoint.txt") == nil || os.Chmod("/work/inputs/data/checkpoint.txt", 0666) == nil || os.Rename("/work/inputs", "/work/stolen") == nil {
		fail()
	}
	if err = os.WriteFile("stale", []byte("must disappear"), 0600); err != nil {
		fail()
	}
	// The reset has no DAC_OVERRIDE. It must also remove directories that their owner cannot read.
	for name, mode := range map[string]os.FileMode{"tree/none": 0, "tree/blind": 0300, "tree/plain": 0755} {
		if os.MkdirAll(name, 0700) != nil || os.WriteFile(name+"/stale", []byte("must disappear"), 0600) != nil || os.Chmod(name, mode) != nil {
			fail()
		}
	}
	// The Linux fixture and explicit v2 provider mount enforce the work bound.
	flood, err := os.Create("limit-probe")
	if err != nil {
		fail()
	}
	chunk := make([]byte, 1<<20)
	bounded := false
	for i := 0; i < 17; i++ {
		if _, err = flood.Write(chunk); err != nil {
			bounded = true
			break
		}
	}
	flood.Close()
	os.Remove("limit-probe")
	if !bounded {
		fail()
	}
	content := bytes.Repeat([]byte("x"), 65536)
	out := program.Output{Version: 2, State: in.Event.Data, Actions: []program.Action{{Kind: "artifact", Content: content, MediaType: "text/plain", Artifact: &program.Artifact{Digest: program.Digest(content), Size: int64(len(content))}}}}
	if _, err = os.Stdout.Write(runtimewire.OutputBytes(out)); err != nil {
		fail()
	}
	os.Exit(0)
}
