package runtimewire

import (
	"github.com/eren23/runtime-orchestrator/internal/program"
	"testing"
)

func TestV2OutputRequiresExactCompleteSupplements(t *testing.T) {
	for _, raw := range []string{
		`{"Output":{"Version":2,"State":{},"Actions":[]},"State":"e30=","Messages":[]}`,
		`{"Output":{"Version":2,"State":null,"Actions":[{"Kind":"message","Message":{"n":9007199254740993}}]},"State":"e30=","Messages":[]}`,
		`{"Output":{"Version":2,"State":null,"Actions":[]},"State":"e30=","Messages":[],"control":"spoof"}`,
	} {
		if _, err := DecodeOutput([]byte(raw)); err == nil {
			t.Fatal("invalid v2 supplements accepted", raw)
		}
	}
	good := OutputBytes(program.Output{Version: 2, State: []byte(" {}\n"), Actions: []program.Action{{Kind: "message", Recipient: "self", Message: []byte(" {\"n\":9007199254740993}\n")}}})
	if _, err := DecodeOutput(good); err != nil {
		t.Fatal("valid v2 output", err)
	}
}
