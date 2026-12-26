package program

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/core"
	"testing"
)

func TestV2OutputBoundsAndExplicitManifest(t *testing.T) {
	content := bytes.Repeat([]byte("a"), 65536)
	out := AssignIdentities("d", Output{Version: 2, State: append([]byte(`"`), append(bytes.Repeat([]byte("s"), 32766), '"')...), Actions: []Action{{Kind: "artifact", Artifact: &Artifact{Digest: Digest(content), Size: int64(len(content))}, Content: content, MediaType: "text/plain"}}, NextInputManifest: []byte(`{"version":1,"application":"a","application_version":"1","instructions":"","files":[]}`)})
	if err := out.Validate(); err != nil {
		t.Fatal("legal64KiB artifact", err)
	}
	out.Actions = append(out.Actions, Action{Kind: "message", Recipient: "self", Message: []byte(`0`)})
	out = AssignIdentities("d", out)
	if out.Validate() == nil {
		t.Fatal("aggregate over64KiB accepted")
	}
	out.Actions = out.Actions[:1]
	out.State = append(out.State, ' ')
	if out.Validate() == nil {
		t.Fatal("state over32KiB accepted")
	}
}
func TestV1OmitsV2Fields(t *testing.T) {
	out := Output{State: []byte(`{}`)}
	if out.Version != 0 || out.NextInputManifest != nil {
		t.Fatal("invalid fixture")
	}
	out.NextInputManifest = []byte(`{}`)
	if out.Validate() == nil {
		t.Fatal("v1 accepted v2 manifest")
	}
}

// Only a version 2 program can ask for the sender of a message, and only a message event can have one.
func TestMessageSenderNeedsV2AndAMessage(t *testing.T) {
	oci := &OCI{PoolID: "p", PoolRevision: "r", ProfileRevision: "f", Image: "local/x@sha256:" + Digest(nil)}
	for _, p := range []Script{{Version: "oci-step/v2", OCI: oci, InputManifest: []byte(`{}`)}, {Version: "oci-step/v1", OCI: oci}, {Version: "scripted/v1", State: []byte(`{}`)}} {
		if err := p.Validate(); err != nil {
			t.Fatal(p.Version, err)
		}
		if raw, _ := json.Marshal(p); bytes.Contains(raw, []byte("sender")) {
			t.Fatal("the field changes the identity of a program that does not use it", string(raw))
		}
		p.MessageSender = true
		if raw, _ := json.Marshal(p); !bytes.Contains(raw, []byte(`"message_sender":true`)) {
			t.Fatal("clients register another name", string(raw))
		}
		if ok := p.Validate() == nil; ok != (p.Version == "oci-step/v2") {
			t.Fatal(p.Version, ok)
		}
	}
	in := Input{Version: 2, ProgramVersion: "oci-step/v2", ProgramDigest: Digest(nil), InputManifest: []byte(`{}`), ActivationGeneration: 1, PolicyRevision: 1, RoutingGeneration: 1, Scope: core.Scope{OrganizationID: "o", ExperimentID: "r"}, AgentID: "b", ActivationID: "a", DecisionID: "d", CellID: "c", State: []byte(`{}`), Event: Event{ID: "e", Kind: "message", Data: []byte(`{}`)}, MessageSender: "x"}
	if err := in.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*Input){
		"another kind": func(i *Input) { i.Event.Kind = "gateway_result" },
		"version 1":    func(i *Input) { i.Version, i.InputManifest = 1, nil },
		"unsafe name":  func(i *Input) { i.MessageSender = "a/b" },
	} {
		wrong := in
		change(&wrong)
		if wrong.Validate() == nil {
			t.Fatal(name)
		}
	}
}

// A legacy message can carry unused content. Version 2 must reject the same mixed fields.
func TestActionVariantsAcrossVersions(t *testing.T) {
	a := Action{ID: "a", Kind: "message", Recipient: "b", Message: []byte("{}"), Content: []byte("x")}
	if _, ok := a.variant(false).(messageBody); !ok || a.variant(true) != nil {
		t.Fatal("message version")
	}
	a.Content = nil
	if _, ok := a.variant(true).(messageBody); !ok {
		t.Fatal("message")
	}
	a.Artifact = &Artifact{}
	if a.variant(false) != nil || a.variant(true) != nil {
		t.Fatal("mixed message")
	}
	if _, ok := (Action{Kind: "finish"}).variant(true).(finishBody); !ok {
		t.Fatal("finish")
	}
	if (Action{Kind: "other"}).variant(false) != nil {
		t.Fatal("unknown kind")
	}
}

// An artifact must identify the exact bytes for version 2. A legacy digest must still have valid hex.
func TestArtifactVariantBounds(t *testing.T) {
	content := []byte("hi")
	good := Action{ID: "a", Kind: "artifact", MediaType: "text/plain", Content: content, Artifact: &Artifact{ID: "f", Size: 2, Digest: Digest(content)}}
	if good.variant(true) == nil || good.variant(false) == nil {
		t.Fatal("valid artifact")
	}
	for _, mutate := range []func(*Action){
		func(a *Action) { a.Content = []byte("no") },
		func(a *Action) { a.Content = []byte("bad size") },
		func(a *Action) { a.MediaType = "text/plain; charset=utf-8" },
		func(a *Action) { a.Message = []byte("{}") },
		func(a *Action) { a.Recipient = "self" },
		func(a *Action) { a.MediaType = "Text/Plain" },
		func(a *Action) { a.MediaType = "text/" + string(bytes.Repeat([]byte("a"), 124)) },
		func(a *Action) {
			a.Content = bytes.Repeat([]byte("x"), MaxBodyV2+1)
			a.Artifact = &Artifact{ID: "f", Size: int64(len(a.Content)), Digest: Digest(a.Content)}
		},
	} {
		a := good
		mutate(&a)
		if a.variant(true) != nil {
			t.Fatal(a)
		}
	}
	good.Artifact.Digest = string(bytes.Repeat([]byte("x"), 64))
	if good.variant(false) != nil {
		t.Fatal("non-hex digest")
	}
}
