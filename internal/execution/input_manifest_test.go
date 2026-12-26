package execution

import (
	"bytes"
	"encoding/json"
	"github.com/eren23/runtime-orchestrator/internal/inputbundle"
	"github.com/eren23/runtime-orchestrator/internal/program"
	"strings"
	"testing"
)

func manifestBytes(paths ...string) []byte {
	files := []map[string]any{}
	for _, p := range paths {
		files = append(files, map[string]any{"path": p, "ref": ArtifactRef{Version: 1, ID: "input-fixture", SHA256: program.Digest([]byte("x")), Size: 1, MediaType: "text/plain"}})
	}
	b, _ := json.Marshal(map[string]any{"version": 1, "application": "portable", "application_version": "1", "instructions": "Use exact bytes", "files": files})
	return b
}
func TestInputManifestPortablePathsAndWholeBundle(t *testing.T) {
	raw := manifestBytes("data/example.txt", "README.md")
	m, e := DecodeInputManifest(raw)
	if e != nil || len(m.Files) != 2 {
		t.Fatal(m, e)
	}
	for _, p := range []string{"/abs", "../parent", "a/../b", "a//b", "./a", "a/.", "C:/file", `a\b`, "a%2fb", "nul.txt", "COM1", "a.", "a ", "é", "a\x00b", "https://host/a"} {
		if _, e := DecodeInputManifest(manifestBytes(p)); e == nil {
			t.Errorf("ambiguous path accepted: %q", p)
		}
	}
	for _, paths := range [][]string{{"a", "a"}, {"A", "a"}, {"a", "a/b"}, {"a/b", "A"}} {
		if _, e := DecodeInputManifest(manifestBytes(paths...)); e == nil {
			t.Fatal("path collision", paths)
		}
	}
	if _, e := DecodeInputManifest(manifestBytes(strings.Split(strings.Repeat("a,", 17), ",")[:17]...)); e == nil {
		t.Fatal("17 files")
	}
	one := manifestBytes("a")
	var v map[string]any
	if e = json.Unmarshal(one, &v); e != nil {
		t.Fatal(e)
	}
	files := v["files"].([]any)
	ref := files[0].(map[string]any)["ref"].(map[string]any)
	// Derive boundary independently from the wire size, including size digits.
	ref["size"] = float64(65000)
	wire, _ := json.Marshal(v)
	ref["size"] = float64(65536 - len(wire))
	wire, _ = json.Marshal(v)
	if _, e = DecodeInputManifest(wire); e != nil {
		t.Fatal("exact aggregate cap", len(wire), ref["size"], e)
	}
	ref["size"] = ref["size"].(float64) + 1
	wire, _ = json.Marshal(v)
	if _, e = DecodeInputManifest(wire); e == nil {
		t.Fatal("one-byte aggregate overflow")
	}
	for _, bad := range [][]byte{bytes.Replace(one, []byte(`"version":1`), []byte(`"version":1,"version":1`), 1), bytes.Replace(one, []byte(`"path":"a"`), []byte(`"path":"a","symlink":"b"`), 1), append(one, []byte(` {}`)...)} {
		if _, e = DecodeInputManifest(bad); e == nil {
			t.Fatal("ambiguous manifest", string(bad))
		}
	}
}

func TestInputRawContentRejectsArchivesAndPreservesPlainBytes(t *testing.T) {
	for _, b := range [][]byte{[]byte("PK\x03\x04archive"), {0x1f, 0x8b, 0}, []byte("7z\xbc\xaf\x27\x1cdata"), append(append(make([]byte, 257), []byte("ustar")...), 0)} {
		ref := ArtifactRef{Version: 1, ID: "input-test", SHA256: program.Digest(b), Size: int64(len(b)), MediaType: "application/octet-stream"}
		if inputbundle.ValidateInputContent(ref, b) == nil {
			t.Fatal("archive accepted")
		}
	}
	plain := []byte("  π\n9007199254740993 ")
	ref := ArtifactRef{Version: 1, ID: "input-test", SHA256: program.Digest(plain), Size: int64(len(plain)), MediaType: "text/plain"}
	if e := inputbundle.ValidateInputContent(ref, plain); e != nil {
		t.Fatal(e)
	}
	ref.MediaType = "application/zip"
	if inputbundle.ValidateInputContent(ref, plain) == nil {
		t.Fatal("declared archive accepted")
	}
}
