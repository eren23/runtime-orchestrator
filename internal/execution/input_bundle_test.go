package execution

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"testing"
)

func TestInputBundleBindsOrderedPathsFullRefsAndExactContent(t *testing.T) {
	content := []byte(" \n{\"n\":9007199254740993,\"u\":\"π\"}\n")
	ref := ArtifactRef{Version: 1, ID: "input-x", SHA256: program.Digest(content), Size: int64(len(content)), MediaType: "text/plain"}
	manifest, _ := json.Marshal(InputManifest{Version: 1, Application: "a", ApplicationVersion: "1", Files: []inputbundle.InputFile{{Path: "data/a.txt", Ref: ref}}})
	good := inputbundle.InputBundle{Manifest: append([]byte(" \n"), manifest...), Files: []inputbundle.ResolvedInputFile{{Path: "data/a.txt", Ref: ref, Content: content}}}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(good.Files[0].Content, content) {
		t.Fatal("bytes changed")
	}
	cases := []func(*inputbundle.InputBundle){
		func(b *inputbundle.InputBundle) { b.Files[0].Path = "data/b.txt" },
		func(b *inputbundle.InputBundle) { b.Files[0].Ref.MediaType = "application/json" },
		func(b *inputbundle.InputBundle) { b.Files[0].Content = []byte("tampered") },
		func(b *inputbundle.InputBundle) { b.Files = nil },
		func(b *inputbundle.InputBundle) { b.Files = append(b.Files, b.Files[0]) },
	}
	for i, change := range cases {
		b := good
		b.Files = append([]inputbundle.ResolvedInputFile(nil), good.Files...)
		change(&b)
		if b.Validate() == nil {
			t.Fatalf("tamper %d accepted", i)
		}
	}
}
