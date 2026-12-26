package program

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestAssignIdentitiesOwnsActionAndArtifactWithoutMutatingProposal(t *testing.T) {
	original := Output{State: []byte(`{}`), Actions: []Action{{ID: "caller", Kind: "artifact", Artifact: &Artifact{ID: "spoof", Digest: Digest([]byte("x")), Size: 1}, Content: []byte("x")}}}
	got := AssignIdentities("decision", original)
	if got.Actions[0].ID != ActionID("decision", 0) || got.Actions[0].Artifact.ID != got.Actions[0].ID {
		t.Fatal("nested identity not assigned")
	}
	if original.Actions[0].ID != "caller" || original.Actions[0].Artifact.ID != "spoof" {
		t.Fatal("proposal mutated")
	}
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestAssignIdentitiesPreservesLegacyValidEncoding(t *testing.T) {
	for _, actions := range [][]Action{nil, {}, {{ID: ActionID("d", 0), Kind: "artifact", Artifact: &Artifact{ID: ActionID("d", 0), Digest: Digest(nil)}}}} {
		original := Output{State: []byte(`{}`), Actions: actions}
		before, _ := json.Marshal(original)
		after, _ := json.Marshal(AssignIdentities("d", original))
		if !bytes.Equal(before, after) {
			t.Fatal("legacy valid encoding changed", string(before), string(after))
		}
	}
}
