package core

import (
	"context"
	"errors"
	"testing"
)

func TestMemoryPolicyAcceptanceAndPause(t *testing.T) {
	s := NewMemory()
	ctx := context.Background()
	k := Scope{"o", "r"}
	s.Create(ctx, k, Budget{Tokens: 10})
	c := Command{OperationID: "p", IdempotencyKey: "p", Kind: CommandUpdate, ExpectedRevision: 1, Payload: []byte(`{}`)}
	if _, e := s.Accept(ctx, k, c); !errors.Is(e, ErrInvalid) {
		t.Fatal("opaque update", e)
	}
	c.Payload = []byte(`{"schema_version":1,"type":"policy.patch","pause_new_admission":true}`)
	if _, e := s.Accept(ctx, k, c); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Reserve(ctx, k, EffectRequest{OperationID: "effect", ExpectedRevision: 2, Maximum: Budget{Tokens: 1}}); !errors.Is(e, ErrDenied) {
		t.Fatal("paused reserve", e)
	}
}
func TestPolicyRejectsCaseAliasAndUnknownFields(t *testing.T) {
	for _, raw := range []string{`{"schema_version":1,"TYPE":"policy.patch","pause_new_admission":true}`, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","ROLE":"observer"}}`, `{"schema_version":1,"type":"policy.patch","agent":{"id":"a","recipients":null}}`, `{"schema_version":1,"type":"policy.patch","limits":{"max_agents":1,"micros":1}}`} {
		if _, e := DecodePolicyPatch([]byte(raw)); !errors.Is(e, ErrInvalid) {
			t.Fatalf("accepted %s: %v", raw, e)
		}
	}
}
